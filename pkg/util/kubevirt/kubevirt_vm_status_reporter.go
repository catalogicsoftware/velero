/*
Copyright the Velero contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package kubevirt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"

	velerov1api "github.com/vmware-tanzu/velero/pkg/apis/velero/v1"
	"github.com/vmware-tanzu/velero/pkg/util/results"

	kbClient "sigs.k8s.io/controller-runtime/pkg/client"
)

// Define constants for KubeVirt VM group and resource names.
const (
	kubeVirtGroup    = "kubevirt.io"
	kubeVirtResource = "virtualmachines"

	configMapRetryInterval = 100 * time.Millisecond
	configMapRetryTimeout  = 2 * time.Second

	vmProgressSuffix = "cc-vm-progress"
)

// kubeVirtVMGroupResource represents the GroupResource identifier for KubeVirt VMs.
var kubeVirtVMGroupResource = schema.GroupResource{
	Group:    kubeVirtGroup,
	Resource: kubeVirtResource,
}

// VMStatus represents the status information for a virtual machine within the backup operation.
type VMStatus struct {
	VMName              string                     `json:"vmName"`
	Status              string                     `json:"status"` // ACTIVE, COMPLETED, FAILED, PARTIAL
	AdditionalResources []AdditionalResourceStatus `json:"additionalResources"`
	Message             string                     `json:"message,omitempty"`
	CbtPvcs             []string                   `json:"cbtPvcs,omitempty"`
}

// AdditionalResourceStatus represents the status information for a resource related to the virtual machine.
type AdditionalResourceStatus struct {
	ResourceType string `json:"resourceType"` // GVR of the resource
	ResourceName string `json:"resourceName"` // <namespace>/<name> format
	Status       string `json:"status"`       // ACTIVE, COMPLETED, FAILED, PARTIAL
	Message      string `json:"message,omitempty"`
}

// itemKey represents a unique identifier for an item during restore processing.
type ItemKey struct {
	Resource  string
	Namespace string
	Name      string
}

// IsKubeVirtVMResource checks if a provided GroupResource matches the KubeVirt VM GroupResource.
func IsKubeVirtVMResource(groupResource schema.GroupResource) bool {
	return groupResource == kubeVirtVMGroupResource
}

// printConfigMapData logs the Data section of the ConfigMap in JSON format
func printConfigMapData(log logrus.FieldLogger, configMap *corev1.ConfigMap) {
	// Convert the ConfigMap data to JSON format for logging
	dataJSON, err := json.MarshalIndent(configMap.Data, "", "  ")
	if err != nil {
		log.Errorf("Failed to marshal ConfigMap data for logging: %v", err)
		return
	}

	// Log the Data section of the ConfigMap
	log.Debugf(" ==> ConfigMap %s/%s Data:\n%s", configMap.Namespace, configMap.Name, string(dataJSON))
}

// extractJobDetails extracts the ID, type, and namespace of a job (either a Backup or Restore) for tracking VM progress.
func extractJobDetails(job interface{}) (string, string, string, error) {
	var jobID, jobType, jobNamespace string

	switch j := job.(type) {
	case *velerov1api.Backup:
		jobID = j.Name
		jobType = "Backup"
		jobNamespace = j.Namespace
	case *velerov1api.Restore:
		jobID = j.Name
		jobType = "Restore"
		jobNamespace = j.Namespace
	default:
		err := fmt.Errorf("unsupported job type: %T", job)
		return "", "", "", err
	}

	return jobID, jobType, jobNamespace, nil
}

// ToError converts a results.Result to an error, or returns nil if there are no errors.
func ToError(r results.Result) error {
	var messages []string

	// Collect Velero-specific errors
	messages = append(messages, r.Velero...)

	// Collect cluster-scoped errors
	messages = append(messages, r.Cluster...)

	// Collect namespace-scoped errors
	for ns, errs := range r.Namespaces {
		for _, err := range errs {
			messages = append(messages, fmt.Sprintf("namespace %s: %s", ns, err))
		}
	}

	// If there are no messages, return nil
	if len(messages) == 0 {
		return nil
	}

	// Join all messages into a single error string
	return errors.New(strings.Join(messages, "; "))
}

// KubeVirtVMStartOp reports the start of a backup for a KubeVirt VM resource,
// creating or updating a ConfigMap to store progress.
func KubeVirtVMStartOp(
	log logrus.FieldLogger,
	vmName, vmNamespace string,
	job interface{}, // Accepts either *velerov1api.Backup or *velerov1api.Restore
	kubeClient kbClient.Client, // Uses kbClient.Client from itemBackupper
) {
	vmKey := fmt.Sprintf("%s/%s", vmNamespace, vmName)

	// The PVC action may have created the VM's entry already, so its status is set without replacing the entry
	err := updateVMEntry(log, kubeClient, job, vmKey, func(vmEntry map[string]any, jobType string) {
		vmEntry["status"] = "ACTIVE"
		vmEntry["message"] = fmt.Sprintf("%s In Progress", jobType)
	})
	if err != nil {
		log.Errorf("Error creating/updating the progress ConfigMap for VM %s: %v", vmKey, err)
	}
}

// KubeVirtVMCbtPvcOp records on a KubeVirt VM's progress entry a disk PVC whose snapshot the backup skips for CBT
func KubeVirtVMCbtPvcOp(log logrus.FieldLogger, vmName string, vmNamespace string, pvcName string, job any,
	kubeClient kbClient.Client) error {

	vmKey := fmt.Sprintf("%s/%s", vmNamespace, vmName)
	err := updateVMEntry(log, kubeClient, job, vmKey, func(vmEntry map[string]any, jobType string) {
		cbtPvcs, _ := vmEntry["cbtPvcs"].([]any)
		for _, cbtPvc := range cbtPvcs {
			if cbtPvc == pvcName {
				return
			}
		}
		vmEntry["cbtPvcs"] = append(cbtPvcs, pvcName)
	})
	if err != nil {
		log.Errorf("Error recording CBT PVC %s/%s of VM %s in the progress ConfigMap: %v", vmNamespace, pvcName, vmKey, err)
		return err
	}

	return nil
}

// KubeVirtVMCompleteActiveOps sets the progress entries still ACTIVE to PARTIAL, with a message that the job holds the
// VM's disks but not the VM
func KubeVirtVMCompleteActiveOps(log logrus.FieldLogger, job any, kubeClient kbClient.Client) {
	err := updateVMEntries(log, kubeClient, job, func(vmEntries map[string]any, jobType string) bool {
		var isChanged bool
		for _, vmEntryValue := range vmEntries {
			vmEntry, ok := vmEntryValue.(map[string]any)
			if !ok || vmEntry["status"] != "ACTIVE" {
				continue
			}

			vmEntry["status"] = "PARTIAL"
			vmEntry["message"] = fmt.Sprintf("%s includes the VM's disks but not the VM", jobType)
			isChanged = true
		}
		return isChanged
	})
	if err != nil {
		log.Errorf("Error completing the VM entries still active in the progress ConfigMap: %v", err)
	}
}

// updateVMEntry applies change to a VM's entry in the job's progress ConfigMap, creating the ConfigMap and the entry
// when missing
func updateVMEntry(log logrus.FieldLogger, kubeClient kbClient.Client, job any, vmKey string,
	change func(vmEntry map[string]any, jobType string)) error {

	return updateVMEntries(log, kubeClient, job, func(vmEntries map[string]any, jobType string) bool {
		vmEntry, ok := vmEntries[vmKey].(map[string]any)
		if !ok {
			vmEntry = map[string]any{
				"vmName":  vmKey,
				"status":  "ACTIVE",
				"message": fmt.Sprintf("%s In Progress", jobType),
			}
			vmEntries[vmKey] = vmEntry
		}
		change(vmEntry, jobType)
		return true
	})
}

// updateVMEntries applies change to the VM entries in the job's progress ConfigMap, and writes the ConfigMap, creating
// it when missing, only when change reports it changed something
// It retries when another writer changed or created the ConfigMap in the meantime
func updateVMEntries(log logrus.FieldLogger, kubeClient kbClient.Client, job any,
	change func(vmEntries map[string]any, jobType string) (isChanged bool)) error {

	jobID, jobType, jobNamespace, err := extractJobDetails(job)
	if err != nil {
		log.Error(err)
		return err
	}

	configMapKey := kbClient.ObjectKey{
		Name:      fmt.Sprintf("%s-%s", jobID, vmProgressSuffix),
		Namespace: jobNamespace,
	}

	var retryReason error
	err = wait.ExponentialBackoff(wait.Backoff{
		Steps:    10,
		Duration: configMapRetryInterval,
		Factor:   1.5,
		Jitter:   0.1,
	}, func() (bool, error) {
		configMap := &corev1.ConfigMap{}
		var isNewConfigMap bool
		if err := kubeClient.Get(context.Background(), configMapKey, configMap); err != nil {
			if apierrors.IsNotFound(err) {
				isNewConfigMap = true
				configMap.ObjectMeta = metav1.ObjectMeta{
					Name:      configMapKey.Name,
					Namespace: configMapKey.Namespace,
					Labels: map[string]string{
						"cc-job-id": jobID,
					},
				}
			} else {
				log.Warnf("Error retrieving ConfigMap %s: %v", configMapKey.Name, err)
				return false, err
			}
		}

		progressData := map[string]any{
			"jobID":   jobID,
			"jobType": jobType,
		}
		if existingData, ok := configMap.Data["vmStatusData"]; ok {
			if err := json.Unmarshal([]byte(existingData), &progressData); err != nil {
				log.Errorf("Failed to unmarshal existing data in ConfigMap %s: %v", configMapKey.Name, err)
				return false, err
			}
		}

		vmEntries, ok := progressData["vms"].(map[string]any)
		if !ok {
			vmEntries = map[string]any{}
			progressData["vms"] = vmEntries
		}

		if !change(vmEntries, jobType) {
			return true, nil
		}

		progressDataJSON, err := json.Marshal(progressData)
		if err != nil {
			log.Errorf("Failed to marshal updated data for ConfigMap %s: %v", configMapKey.Name, err)
			return false, err
		}
		if configMap.Data == nil {
			configMap.Data = map[string]string{}
		}
		configMap.Data["vmStatusData"] = string(progressDataJSON)

		if isNewConfigMap {
			err = kubeClient.Create(context.Background(), configMap)
		} else {
			err = kubeClient.Update(context.Background(), configMap)
		}
		if err != nil {
			if apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) {
				log.Warnf("ConfigMap %s changed while it was being written, retrying", configMapKey.Name)
				retryReason = err
				return false, nil
			}

			log.Warnf("Failed to write ConfigMap %s: %v", configMapKey.Name, err)
			return false, err
		}

		log.Infof("Wrote ConfigMap %s with KubeVirt VM %s status", configMapKey.Name, jobType)
		printConfigMapData(log, configMap)
		return true, nil
	})

	// Name the last reason to retry instead of the bare timeout
	if wait.Interrupted(err) && retryReason != nil {
		err = retryReason
	}

	return err
}

// kubeVirtVMOpResult reports the backup result for the primary KubeVirt VM resource,
// updating the ConfigMap to reflect success or failure.
func KubeVirtVMOpResult(
	log logrus.FieldLogger,
	groupResource schema.GroupResource,
	name string, namespace string,
	job interface{}, // Accepts either *velerov1api.Backup or *velerov1api.Restore
	success bool,
	err error,
	kubeClient kbClient.Client,
) {
	jobID, jobType, jobNamespace, eerr := extractJobDetails(job)
	if eerr != nil {
		log.Error(eerr)
		return
	}

	configMapName := fmt.Sprintf("%s-%s", jobID, vmProgressSuffix)
	configMapNamespace := jobNamespace
	vmKey := fmt.Sprintf("%s/%s", namespace, name) // Full VM key to locate VM status in ConfigMap

	// Determine status and message based on success or failure
	var status, message string
	if success {
		status = "COMPLETED"
		message = fmt.Sprintf("%s completed successfully", jobType)
		log.Infof("%s succeeded for KubeVirt VM resource: %s : %s/%s, %s: %s", jobType, groupResource.String(), namespace, name, jobType, jobID)
	} else {
		status = "FAILED"
		message = fmt.Sprintf("%s failed: %v", jobType, err)
		log.Errorf("%s failed for KubeVirt VM resource: %s : %s/%s, %s: %s, reason: %v", jobType, groupResource.String(), namespace, name, jobType, jobID, err)
	}

	// Retry loop to update the ConfigMap with the result of the backup
	var retryReason error
	err = wait.ExponentialBackoff(wait.Backoff{
		Steps:    10,
		Duration: configMapRetryInterval,
		Factor:   1.5,
		Jitter:   0.1,
	}, func() (bool, error) {
		configMap := &corev1.ConfigMap{}
		if err := kubeClient.Get(context.TODO(), kbClient.ObjectKey{Name: configMapName, Namespace: configMapNamespace}, configMap); err != nil {
			if apierrors.IsNotFound(err) {
				// A cached read may not see the ConfigMap yet.
				log.Infof("ConfigMap %s not found, retrying", configMapName)
				retryReason = err
				return false, nil
			}
			log.Warnf("Error retrieving ConfigMap %s: %v", configMapName, err)
			return false, err
		}

		// Fetch the existing data from the ConfigMap and update the VM status
		existingData, ok := configMap.Data["vmStatusData"]
		if !ok {
			log.Warnf("ConfigMap %s missing expected 'vmStatusData' key; unable to update VM status", configMapName)
			return false, fmt.Errorf("missing 'vmStatusData' in ConfigMap %s", configMapName)
		}

		var currentData map[string]interface{}
		if err := json.Unmarshal([]byte(existingData), &currentData); err != nil {
			log.Errorf("Failed to unmarshal existing data in ConfigMap %s: %v", configMapName, err)
			return false, err // Unrecoverable error
		}

		// Update VM's backup status and message
		vmsData, ok := currentData["vms"].(map[string]interface{})
		if !ok {
			log.Warnf("ConfigMap %s has an invalid 'vms' structure, cannot update VM status", configMapName)
			return false, fmt.Errorf("invalid 'vms' structure in ConfigMap %s", configMapName)
		}

		vmEntry, ok := vmsData[vmKey].(map[string]interface{})
		if !ok {
			// A cached read may return a copy older than the VM's start.
			log.Infof("VM entry %s missing in ConfigMap %s, retrying", vmKey, configMapName)
			retryReason = fmt.Errorf("VM entry %s missing in ConfigMap %s", vmKey, configMapName)
			return false, nil
		}

		// Set the VM backup result
		vmEntry["status"] = status
		vmEntry["message"] = message

		// Marshal the updated data and save it back to the ConfigMap
		updatedDataJSON, err := json.Marshal(currentData)
		if err != nil {
			log.Errorf("Failed to marshal updated data for ConfigMap %s: %v", configMapName, err)
			return false, err
		}
		configMap.Data["vmStatusData"] = string(updatedDataJSON)

		// Attempt to update the ConfigMap
		if err := kubeClient.Update(context.TODO(), configMap); err != nil {
			if apierrors.IsConflict(err) {
				log.Warnf("Conflict updating ConfigMap %s, retrying", configMapName)
				retryReason = err
				return false, nil // Retry on conflicts
			}
			log.Warnf("Failed to update ConfigMap %s: %v", configMapName, err)
			return false, err
		}

		log.Infof("Updated ConfigMap %s with %s result for KubeVirt VM %s: %s", configMapName, jobType, vmKey, status)
		printConfigMapData(log, configMap)
		return true, nil
	})

	// Name the last reason to retry instead of the bare timeout
	if wait.Interrupted(err) && retryReason != nil {
		err = retryReason
	}

	// Log final error if all retries failed
	if err != nil {
		log.Errorf("Error updating ConfigMap %s for VM %s %s result: %v", configMapName, vmKey, jobType, err)
	}
}

// kubeVirtVMAdditionalResourceOpResult reports the backup result for additional resources related to KubeVirt VMs,
// updating the ConfigMap to reflect success or failure for each additional resource.
func KubeVirtVMAdditionalResourceOpResult(
	log logrus.FieldLogger,
	groupResource schema.GroupResource,
	vmName, vmNamespace string,
	resName, resNamespace string,
	job interface{}, // Accepts either *velerov1api.Backup or *velerov1api.Restore
	success bool,
	err error,
	kubeClient kbClient.Client,
) {
	jobID, jobType, jobNamespace, eerr := extractJobDetails(job)
	if eerr != nil {
		log.Error(eerr)
		return
	}

	configMapName := fmt.Sprintf("%s-%s", jobID, vmProgressSuffix)
	configMapNamespace := jobNamespace
	vmKey := fmt.Sprintf("%s/%s", vmNamespace, vmName) // Unique identifier for the VM in the ConfigMap

	// Set the backup result status and message based on success or failure
	var status, message string
	if success {
		status = "COMPLETED"
		message = fmt.Sprintf("%s of additional resource completed successfully", jobType)
		log.Infof("%s succeeded for additional KubeVirt VM %s/%s -related resource: %s/%s in namespace: %s, %s: %s", jobType, vmNamespace, vmName, groupResource.String(), resName, resNamespace, jobType, jobID)
	} else {
		status = "FAILED"
		message = fmt.Sprintf("%s failed: %v", jobType, err)
		log.Errorf("%s failed for additional KubeVirt VM %s/%s related resource: %s/%s in namespace: %s, %s: %s, reason: %v", jobType, vmNamespace, vmName, groupResource.String(), resName, resNamespace, jobType, jobID, err)
	}

	// Retry loop to update the ConfigMap with the result of the additional resource backup
	var retryReason error
	updateErr := wait.ExponentialBackoff(wait.Backoff{
		Steps:    10,
		Duration: configMapRetryInterval,
		Factor:   1.5,
		Jitter:   0.1,
	}, func() (bool, error) {
		// Retrieve the ConfigMap
		configMap := &corev1.ConfigMap{}
		if err := kubeClient.Get(context.TODO(), kbClient.ObjectKey{Name: configMapName, Namespace: configMapNamespace}, configMap); err != nil {
			if apierrors.IsNotFound(err) {
				// A cached read may not see the ConfigMap yet.
				log.Infof("ConfigMap %s not found, retrying", configMapName)
				retryReason = err
				return false, nil
			}
			log.Warnf("Error retrieving ConfigMap %s: %v", configMapName, err)
			return false, err
		}

		// Fetch and parse existing data from the ConfigMap
		existingData, ok := configMap.Data["vmStatusData"]
		if !ok {
			log.Warnf("ConfigMap %s missing expected 'vmStatusData' key; unable to update additional resource status", configMapName)
			return false, fmt.Errorf("missing 'vmStatusData' in ConfigMap %s", configMapName)
		}

		var currentData map[string]interface{}
		if err := json.Unmarshal([]byte(existingData), &currentData); err != nil {
			log.Errorf("Failed to unmarshal existing data in ConfigMap %s: %v", configMapName, err)
			return false, err // Unrecoverable error
		}

		// Access or initialize the VM entry in the ConfigMap
		vmsData, ok := currentData["vms"].(map[string]interface{})
		if !ok {
			log.Warnf("ConfigMap %s has an invalid 'vms' structure; cannot update additional resource status", configMapName)
			return false, fmt.Errorf("invalid 'vms' structure in ConfigMap %s", configMapName)
		}

		vmEntry, ok := vmsData[vmKey].(map[string]interface{})
		if !ok {
			// A cached read may return a copy older than the VM's start.
			log.Infof("VM entry %s missing in ConfigMap %s, retrying", vmKey, configMapName)
			retryReason = fmt.Errorf("VM entry %s missing in ConfigMap %s", vmKey, configMapName)
			return false, nil
		}

		// Check if the specific additional resource already exists
		additionalResources, ok := vmEntry["additionalResources"].([]interface{})
		if !ok {
			additionalResources = []interface{}{}
		}

		// Update or append the additional resource status
		resourceFound := false
		for _, res := range additionalResources {
			if resource, ok := res.(map[string]interface{}); ok && resource["resourceName"] == fmt.Sprintf("%s/%s", resNamespace, resName) && resource["resourceType"] == groupResource.String() {
				// Update existing resource status and message
				resource["status"] = status
				resource["message"] = message
				resourceFound = true
				break
			}
		}

		// Add new resource entry if it wasn't found
		if !resourceFound {
			additionalResources = append(additionalResources, map[string]interface{}{
				"resourceType": groupResource.String(),
				"resourceName": fmt.Sprintf("%s/%s", resNamespace, resName),
				"status":       status,
				"message":      message,
			})
		}

		// Update the VM entry with the new additional resources list
		vmEntry["additionalResources"] = additionalResources
		vmsData[vmKey] = vmEntry
		currentData["vms"] = vmsData

		// Marshal the updated ConfigMap data
		updatedDataJSON, err := json.Marshal(currentData)
		if err != nil {
			log.Errorf("Failed to marshal updated data for ConfigMap %s: %v", configMapName, err)
			return false, err
		}
		configMap.Data["vmStatusData"] = string(updatedDataJSON)

		// Attempt to update the ConfigMap
		if err := kubeClient.Update(context.TODO(), configMap); err != nil {
			if apierrors.IsConflict(err) {
				log.Warnf("Conflict updating ConfigMap %s, retrying", configMapName)
				retryReason = err
				return false, nil // Retry on conflicts
			}
			log.Warnf("Failed to update ConfigMap %s: %v", configMapName, err)
			return false, err
		}

		log.Infof("Updated ConfigMap %s with %s result for additional KubeVirt VM resource %s/%s: %s", configMapName, jobType, groupResource.String(), resName, status)
		printConfigMapData(log, configMap)
		return true, nil
	})

	// Name the last reason to retry instead of the bare timeout
	if wait.Interrupted(updateErr) && retryReason != nil {
		updateErr = retryReason
	}

	// Log final error if all retries failed
	if updateErr != nil {
		log.Errorf("Error updating ConfigMap %s for additional resource %s/%s %s result: %v", configMapName, groupResource.String(), resName, jobType, updateErr)
	}
}

// ListCbtVmPvcs returns the disk PVCs of the namespace's KubeVirt VMs that have CBT enabled, each with its VM's name
// A stopped VM counts only when offlineCbtEnabled is set
func ListCbtVmPvcs(ctx context.Context, log logrus.FieldLogger, kubeClient kbClient.Client, namespace string,
	offlineCbtEnabled bool) (map[string]string, error) {
	vmList := &unstructured.UnstructuredList{}
	vmList.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   kubeVirtGroup,
		Version: "v1",
		Kind:    "VirtualMachineList",
	})

	if err := kubeClient.List(ctx, vmList, kbClient.InNamespace(namespace)); err != nil {
		if meta.IsNoMatchError(err) || apierrors.IsNotFound(err) {
			return map[string]string{}, nil
		}

		log.Errorf("Failed to list KubeVirt VirtualMachines in namespace %s: %v", namespace, err)
		return nil, fmt.Errorf("listing KubeVirt VirtualMachines in namespace %s: %w", namespace, err)
	}

	vmiNameSet := make(map[string]bool)
	if offlineCbtEnabled {
		vmiList := &unstructured.UnstructuredList{}
		vmiList.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   kubeVirtGroup,
			Version: "v1",
			Kind:    "VirtualMachineInstanceList",
		})

		if err := kubeClient.List(ctx, vmiList, kbClient.InNamespace(namespace)); err != nil {
			log.Errorf("Failed to list KubeVirt VirtualMachineInstances in namespace %s: %v", namespace, err)
			return nil, fmt.Errorf("listing KubeVirt VirtualMachineInstances in namespace %s: %w", namespace, err)
		}

		for i := range vmiList.Items {
			vmiNameSet[vmiList.Items[i].GetName()] = true
		}
	}

	pvcVmNames := make(map[string]string)
	for i := range vmList.Items {
		vmName := vmList.Items[i].GetName()

		// A VirtualMachineInstance has the name of its VirtualMachine
		hasVmi := vmiNameSet[vmName]
		if !isCbtVm(vmList.Items[i].Object, offlineCbtEnabled, hasVmi) {
			continue
		}

		for _, pvcName := range listVmDiskPvcs(vmList.Items[i].Object) {
			pvcVmNames[pvcName] = vmName
		}
	}

	return pvcVmNames, nil
}

// listVmDiskPvcs returns the names of the PVCs and DataVolumes a KubeVirt VM uses as disks
func listVmDiskPvcs(vm map[string]any) []string {
	volumes, volumesFound, err := unstructured.NestedSlice(vm, "spec", "template", "spec", "volumes")
	if err != nil || !volumesFound {
		return nil
	}

	var pvcNames []string
	for _, v := range volumes {
		volume, ok := v.(map[string]any)
		if !ok {
			continue
		}

		if name, found, _ := unstructured.NestedString(volume, "dataVolume", "name"); found {
			pvcNames = append(pvcNames, name)
		}

		if claimName, found, _ := unstructured.NestedString(volume, "persistentVolumeClaim", "claimName"); found {
			pvcNames = append(pvcNames, claimName)
		}
	}

	return pvcNames
}

// isCbtVm tells whether a KubeVirt VM's disks are backed up with CBT rather than from snapshots
func isCbtVm(vm map[string]any, offlineCbtEnabled bool, hasVmi bool) bool {
	if cbtState, found, _ := unstructured.NestedString(vm, "status", "changedBlockTracking", "state"); !found || cbtState != "Enabled" {
		return false
	}

	if ready, found, _ := unstructured.NestedBool(vm, "status", "ready"); found && ready {
		return true
	}

	// Without offline CBT, KubeVirt backs up only a running VM, so a VM that is not ready is snapshotted
	if !offlineCbtEnabled {
		return false
	}

	// KubeVirt backs up a VM offline only when it has no VirtualMachineInstance, a finished one included
	if hasVmi {
		return false
	}

	// A VM that KubeVirt restarts on its own has no VirtualMachineInstance between crash-loop restarts, yet is not stopped
	if runStrategy, found, _ := unstructured.NestedString(vm, "spec", "runStrategy"); found {
		isStopped := runStrategy != "Always" && runStrategy != "RerunOnFailure"
		return isStopped
	}

	// A VM with no run strategy is started and stopped through spec.running instead
	running, found, _ := unstructured.NestedBool(vm, "spec", "running")
	isStopped := found && !running
	return isStopped
}
