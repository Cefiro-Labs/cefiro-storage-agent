package agentwire

// Where Kubernetes records, on a PersistentVolumeClaim, the provisioner its
// class named when it was provisioned: the current annotation, and the beta one
// it still writes beside it. The agent's scope, the views and the wizards read
// them for a claim whose class is not known any more
// (docs/specs/agent-data-scope.md, criterion 8).
const (
	ProvisionerAnnotation     = "volume.kubernetes.io/storage-provisioner"
	ProvisionerAnnotationBeta = "volume.beta.kubernetes.io/storage-provisioner"
)
