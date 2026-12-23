// Package mountmaintenance renews managed CSI mounts through guarded Kubernetes
// effects. It never calls umount on a workload or deletes a Ceph key.
package mountmaintenance

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// MountProbe is the report a helper probe pod writes to its log (RunProbe) and
// the agent reads back (readProbeResult) and keeps in the journal. Only the
// agent writes and reads it. It never includes mount options, process
// arguments or key material.
type MountProbe struct {
	Protocol                int      `json:"protocol"`
	Nonce                   string   `json:"nonce"`
	BootID                  string   `json:"boot_id"`
	Kernel                  string   `json:"kernel"`
	FIPS                    bool     `json:"fips"`
	Mounts                  int      `json:"mounts"`
	RBDDevices              int      `json:"rbd_devices"`
	NBDDevices              int      `json:"nbd_devices"`
	KernelClients           int      `json:"kernel_clients"`
	IdentifiedKernelClients int      `json:"identified_kernel_clients,omitempty"`
	FuseClients             int      `json:"fuse_clients"`
	CredentialUsers         []string `json:"credential_users"`
	Error                   string   `json:"error,omitempty"`
}

// RunProbe executes only in a short-lived, explicitly authorized helper pod.
// debugfs is mounted privately to include detached kernel clients which are
// invisible in mountinfo. All host volumes and the private debugfs are read-only.
func RunProbe(nonce string, output io.Writer) int {
	p := MountProbe{Protocol: 1, Nonce: nonce}
	if err := unix.Mount("debugfs", probeDebugFS, "debugfs", unix.MS_RDONLY|unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, ""); err != nil {
		p.Error = "Cannot inspect kernel Ceph clients: private debugfs mount unavailable"
	} else {
		defer func() { _ = unix.Unmount(probeDebugFS, 0) }()
		if err := inspectHost(&p, "/host-proc", "/host-sys", probeDebugFS); err != nil {
			p.Error = "Host mount inventory is incomplete: " + err.Error()
		}
	}
	if err := json.NewEncoder(output).Encode(p); err != nil || p.Error != "" {
		return 1
	}
	return 0
}

// Host file access, replaceable in tests to simulate processes exiting mid-read.
var hostOpen, hostReadlink = os.Open, os.Readlink

func readSmall(path string) (string, error) {
	f, err := hostOpen(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil {
		return "", fmt.Errorf("bounded host read failed: %w", err)
	}
	if len(b) > 4096 {
		return "", fmt.Errorf("bounded host read failed")
	}
	return strings.TrimSpace(string(b)), nil
}

func inspectHost(p *MountProbe, proc, sys, debug string) error {
	p.CredentialUsers = []string{}
	if err := inspectHostIdentity(p, proc); err != nil {
		return err
	}
	if err := inspectKernelDevices(p, sys, debug); err != nil {
		return err
	}
	if err := inspectNBDDevices(p, sys); err != nil {
		return err
	}
	return inspectProcesses(p, proc)
}

func countCephMounts(r io.Reader, p *MountProbe) (int, error) {
	s := bufio.NewScanner(io.LimitReader(r, 16<<20+1))
	s.Buffer(make([]byte, 4096), 1<<20)
	n, size := 0, 0
	for s.Scan() {
		size += len(s.Bytes()) + 1
		if size > 16<<20 {
			return 0, fmt.Errorf("mount inventory exceeds verification limit")
		}
		parts := strings.SplitN(s.Text(), " - ", 2)
		if len(parts) != 2 {
			return 0, fmt.Errorf("invalid mount inventory")
		}
		// The kernel separates type, source and options by one space and escapes
		// a space inside them. A mount made with an empty source leaves its field
		// empty, which is a line like any other.
		fields := strings.Split(parts[1], " ")
		if len(fields) < 3 || fields[0] == "" || fields[2] == "" {
			return 0, fmt.Errorf("invalid mount inventory")
		}
		if fields[0] == "ceph" || strings.Contains(fields[0], "ceph-fuse") || fields[0] == "fuse.ceph" {
			n++
			if fields[0] == "ceph" && !recordCredential(p, fields[2], fields[1]) {
				return 0, fmt.Errorf("CephFS credential identity unavailable")
			}
		}
	}
	if s.Err() != nil {
		return 0, fmt.Errorf("incomplete mount inventory")
	}
	return n, nil
}

var csiCredentialUser = regexp.MustCompile(`^csi-(rbd|cephfs)-node\.[0-9]+$`)

func recordCredential(p *MountProbe, options, source string) bool {
	user := ""
	for _, option := range strings.Split(options, ",") {
		if strings.HasPrefix(option, "name=") {
			user = strings.TrimPrefix(option, "name=")
			break
		}
	}
	if user == "" && strings.Contains(source, "@") {
		user = strings.SplitN(source, "@", 2)[0]
	}
	if user == "" {
		return false
	}
	user = strings.TrimPrefix(user, "client.")
	if !csiCredentialUser.MatchString(user) {
		user = "unsupported-client"
	}
	if !slices.Contains(p.CredentialUsers, user) {
		p.CredentialUsers = append(p.CredentialUsers, user)
	}
	return true
}

func compatibleKernel(version string, fips bool) bool {
	var major, minor int
	if _, err := fmt.Sscanf(version, "%d.%d", &major, &minor); err != nil {
		return false
	}
	return major > 7 || major == 7 && (!fips || minor >= 2)
}

func inspectHostIdentity(p *MountProbe, proc string) error {
	var err error
	p.BootID, err = readSmall(filepath.Join(proc, "sys/kernel/random/boot_id"))
	if err != nil || p.BootID == "" {
		return fmt.Errorf("boot identity unavailable")
	}
	p.Kernel, err = readSmall(filepath.Join(proc, "sys/kernel/osrelease"))
	if err != nil {
		return fmt.Errorf("kernel version unavailable")
	}
	fips, err := readSmall(filepath.Join(proc, "sys/crypto/fips_enabled"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("FIPS state unavailable")
	}
	if err == nil && fips != "0" && fips != "1" {
		return fmt.Errorf("invalid FIPS state")
	}
	p.FIPS = fips == "1"
	if !compatibleKernel(p.Kernel, p.FIPS) {
		return fmt.Errorf("kernel does not support AES256K (Linux 7.0+, or 7.2+ with FIPS, required)")
	}
	return nil
}

func inspectKernelDevices(p *MountProbe, sys, debug string) error {
	clients, err := os.ReadDir(filepath.Join(debug, "ceph"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("kernel Ceph client inventory unavailable")
	}
	for _, c := range clients {
		if c.IsDir() {
			p.KernelClients++
			// libceph exposes its authenticated client name in this client's
			// own options, even when no CephFS mount or RBD map remains.
			opts, e := readSmall(filepath.Join(debug, "ceph", c.Name(), "client_options"))
			if e == nil && recordCredential(p, opts, "") {
				p.IdentifiedKernelClients++
			}
		}
	}
	devices, err := os.ReadDir(filepath.Join(sys, "bus/rbd/devices"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("RBD device inventory unavailable")
	}
	p.RBDDevices = len(devices)
	for _, device := range devices {
		// config_info contains the original map request, potentially including
		// secrets. Extract only the CSI username; never return the raw content.
		info, e := readSmall(filepath.Join(sys, "bus/rbd/devices", device.Name(), "config_info"))
		if e != nil {
			return fmt.Errorf("RBD credential identity unavailable")
		}
		fields := strings.Fields(info)
		if len(fields) < 2 || !recordCredential(p, fields[1], "") {
			return fmt.Errorf("RBD credential identity unavailable")
		}
	}
	return nil
}

func inspectNBDDevices(p *MountProbe, sys string) error {
	blocks, err := os.ReadDir(filepath.Join(sys, "class/block"))
	if err != nil {
		return fmt.Errorf("block device inventory unavailable")
	}
	for _, b := range blocks {
		if !strings.HasPrefix(b.Name(), "nbd") {
			continue
		}
		pid, e := readSmall(filepath.Join(sys, "class/block", b.Name(), "pid"))
		if e != nil && !errors.Is(e, os.ErrNotExist) {
			return fmt.Errorf("NBD device inventory unavailable")
		}
		if e == nil && pid != "" && pid != "0" {
			p.NBDDevices++
		}
	}
	return nil
}

func inspectProcesses(p *MountProbe, proc string) error {
	processes, err := os.ReadDir(proc)
	if err != nil {
		return fmt.Errorf("process inventory unavailable")
	}
	seen, count := map[string]bool{}, 0
	for _, process := range processes {
		if _, err := strconv.Atoi(process.Name()); err != nil {
			continue
		}
		count++
		if count > 32768 {
			return fmt.Errorf("process inventory exceeds verification limit")
		}
		if err := inspectProcess(p, filepath.Join(proc, process.Name()), seen); err != nil {
			return err
		}
	}
	if len(seen) == 0 {
		return fmt.Errorf("no host mount namespaces observed")
	}
	return nil
}

// processExited reports errors the kernel returns for a process that exited
// after /proc was listed: ENOENT (gone from the directory) or ESRCH (task
// reaped while its entry was open). Permission errors still fail closed.
func processExited(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ESRCH)
}

func inspectProcess(p *MountProbe, base string, seen map[string]bool) error {
	comm, e := readSmall(filepath.Join(base, "comm"))
	if processExited(e) {
		return nil
	}
	if e != nil {
		return fmt.Errorf("process identity unavailable")
	}
	if strings.Contains(comm, "ceph-fuse") {
		p.FuseClients++
	}
	ns, e := hostReadlink(filepath.Join(base, "ns/mnt"))
	if processExited(e) {
		return nil
	} // exited process/kernel thread
	// Without ptrace read access the kernel answers an empty link, not an
	// error: counting it would fold every such process into one namespace.
	if e != nil || ns == "" {
		return fmt.Errorf("mount namespace unavailable")
	}
	if seen[ns] {
		return nil
	}
	f, e := hostOpen(filepath.Join(base, "mountinfo"))
	// EINVAL: a zombie whose mount namespace was already released (the
	// kernel's mountinfo open finds no nsproxy). It holds no mounts.
	if processExited(e) || errors.Is(e, unix.EINVAL) {
		return nil
	}
	if e != nil {
		return fmt.Errorf("mount inventory unavailable")
	}
	n, e := countCephMounts(f, p)
	_ = f.Close()
	if e != nil {
		return e
	}
	p.Mounts += n
	seen[ns] = true
	return nil
}

const probeDebugFS = "/debugfs"
