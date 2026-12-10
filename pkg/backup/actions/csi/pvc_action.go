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

package csi

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	snapshotv1api "github.com/kubernetes-csi/external-snapshotter/client/v7/apis/volumesnapshot/v1"
	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	corev1api "k8s.io/api/core/v1"
	storagev1api "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	_ "k8s.io/client-go/plugin/pkg/client/auth/gcp"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/vmware-tanzu/velero/internal/catalogic"
	velerov1api "github.com/vmware-tanzu/velero/pkg/apis/velero/v1"
	velerov2alpha1 "github.com/vmware-tanzu/velero/pkg/apis/velero/v2alpha1"
	"github.com/vmware-tanzu/velero/pkg/client"
	"github.com/vmware-tanzu/velero/pkg/kuberesource"
	"github.com/vmware-tanzu/velero/pkg/label"
	plugincommon "github.com/vmware-tanzu/velero/pkg/plugin/framework/common"
	"github.com/vmware-tanzu/velero/pkg/plugin/velero"
	biav2 "github.com/vmware-tanzu/velero/pkg/plugin/velero/backupitemaction/v2"
	uploaderUtil "github.com/vmware-tanzu/velero/pkg/uploader/util"
	"github.com/vmware-tanzu/velero/pkg/util/boolptr"
	"github.com/vmware-tanzu/velero/pkg/util/csi"
	kubeutil "github.com/vmware-tanzu/velero/pkg/util/kube"
	kubevirtutil "github.com/vmware-tanzu/velero/pkg/util/kubevirt"

	// Add this:
	snapshotterclientset "github.com/kubernetes-csi/external-snapshotter/client/v7/clientset/versioned"
	snapshotter "github.com/kubernetes-csi/external-snapshotter/client/v7/clientset/versioned/typed/volumesnapshot/v1"
)

// pvcBackupItemAction is a backup item action plugin for Velero.
type pvcBackupItemAction struct {
	log            logrus.FieldLogger
	crClient       crclient.Client
	snapshotClient snapshotter.SnapshotV1Interface

	cbtVmPvcsCache      map[string]cbtVmPvcsCacheEntry // keyed by job ID and namespace
	cbtVmPvcsCacheMutex sync.Mutex
}

type cbtVmPvcsCacheEntry struct {
	pvcVmNames map[string]string // map[pvc_name]vm_name
	created    time.Time
}

// liveCopyDrivers is a list of drivers for which we will skip creating the snapshot and will copy data live
// Must match liveCopyDrivers in amdslib/utils/utils.go
var liveCopyDrivers = []string{"nfs.csi.k8s.io", "efs.csi.aws.com", "linodebs.csi.linode.com",
	"rancher.io/local-path", "k8s.io/minikube-hostpath", "smb.csi.k8s.io", "azlocal.csi.azure.com"}

// AppliesTo returns information indicating that the PVCBackupItemAction
// should be invoked to backup PVCs.
func (p *pvcBackupItemAction) AppliesTo() (velero.ResourceSelector, error) {
	return velero.ResourceSelector{
		IncludedResources: []string{"persistentvolumeclaims"},
	}, nil
}

func (p *pvcBackupItemAction) validateBackup(backup velerov1api.Backup) (valid bool) {
	if backup.Status.Phase == velerov1api.BackupPhaseFinalizing ||
		backup.Status.Phase == velerov1api.BackupPhaseFinalizingPartiallyFailed {
		p.log.WithFields(
			logrus.Fields{
				"Backup": fmt.Sprintf("%s/%s", backup.Namespace, backup.Name),
				"Phase":  backup.Status.Phase,
			},
		).Debug("Backup is in finalizing phase. Skip this PVC.")
		return false
	}

	return true
}

func (p *pvcBackupItemAction) validatePVCandPV(
	pvc corev1api.PersistentVolumeClaim,
	item runtime.Unstructured,
) (
	valid bool,
	updateItem runtime.Unstructured,
	pv *corev1api.PersistentVolume,
	err error,
) {
	updateItem = item

	// no storage class: we don't know how to map to a VolumeSnapshotClass
	if pvc.Spec.StorageClassName == nil {
		return false,
			updateItem,
			nil,
			errors.Errorf(
				"Cannot snapshot PVC %s/%s, PVC has no storage class.",
				pvc.Namespace, pvc.Name)
	}

	p.log.Debugf(
		"Fetching underlying PV for PVC %s",
		fmt.Sprintf("%s/%s", pvc.Namespace, pvc.Name),
	)

	// Do nothing if this is not a CSI provisioned volume
	pv, err = kubeutil.GetPVForPVC(&pvc, p.crClient)
	if err != nil {
		return false, updateItem, nil, errors.WithStack(err)
	}

	if pv.Spec.PersistentVolumeSource.CSI == nil {
		p.log.Infof(
			"Skipping PVC %s/%s, associated PV %s is not a CSI volume",
			pvc.Namespace, pvc.Name, pv.Name)

		kubeutil.AddAnnotations(
			&pvc.ObjectMeta,
			map[string]string{
				velerov1api.SkippedNoCSIPVAnnotation: "true",
			})
		data, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&pvc)
		updateItem = &unstructured.Unstructured{Object: data}
		return false, updateItem, nil, err
	}

	return true, updateItem, pv, nil
}

func (p *pvcBackupItemAction) createVolumeSnapshot(
	pv *corev1api.PersistentVolume,
	pvc corev1api.PersistentVolumeClaim,
	backup *velerov1api.Backup,
	snapshotState *string,
	snapshotStateMessage *string,
) (
	vs *snapshotv1api.VolumeSnapshot,
	storageClass *storagev1api.StorageClass,
	skip bool,
	err error,
) {
	jobID := backup.Name
	p.log.Debugf("Fetching storage class for PV %s", *pvc.Spec.StorageClassName)
	storageClass = new(storagev1api.StorageClass)
	if err := p.crClient.Get(
		context.TODO(), crclient.ObjectKey{Name: *pvc.Spec.StorageClassName},
		storageClass,
	); err != nil {
		message := fmt.Sprintf("Storage Class %s not found", *pvc.Spec.StorageClassName)
		newErr := errors.Wrapf(err, message)
		p.log.Error(newErr.Error())
		uErr := catalogic.UpdateSnapshotProgress(
			&pvc,
			nil,
			nil,
			"error",
			message,
			jobID,
			p.log,
		)
		if uErr != nil {
			p.log.Error(err, "<SNAPSHOT PROGRESS UPDATE> Failed to update snapshot progress. Continuing...")
		}
		return nil, nil, false, errors.Wrap(err, "error getting storage class")
	}

	if shouldSkipSnapshot, err := p.shouldSkipSnapshot(&pvc, pv.Name, storageClass.Provisioner, backup); err != nil {
		return nil, nil, false, err
	} else if shouldSkipSnapshot {
		return nil, nil, true, nil
	}

	p.log.Debugf("Fetching VolumeSnapshotClass for %s", storageClass.Provisioner)
	vsClass, err := csi.GetVolumeSnapshotClass(
		storageClass.Provisioner,
		backup,
		&pvc,
		p.log,
		p.crClient,
	)
	if err != nil {
		// Surface the failure on the CSI snapshot-progress channel (relayed to
		// KubeAgent) with the resolver's own actionable message, and return the
		// error unwrapped so the backup-item error isn't padded with a redundant
		// "failed to get VolumeSnapshotClass for StorageClass ..." prefix.
		*snapshotState = "error"
		*snapshotStateMessage = err.Error()
		p.log.Error(err.Error())
		return nil, nil, false, err
	}
	p.log.Infof(
		"Using VolumeSnapshotClass %s for PVC %s/%s (StorageClass %s, driver %s)",
		vsClass.Name, pvc.Namespace, pvc.Name, storageClass.Name, storageClass.Provisioner,
	)

	vsLabels := map[string]string{}
	for k, v := range pvc.ObjectMeta.Labels {
		vsLabels[k] = v
	}
	vsLabels[velerov1api.BackupNameLabel] = label.GetValidName(backup.Name)

	// If deletetionPolicy is not Retain, then in the event of a disaster, the namespace is lost with the volumesnapshot object in it,
	// the underlying volumesnapshotcontent and the volume snapshot in the storage provider is also deleted.
	// In such a scenario, the backup objects will be useless as the snapshot handle itself will not be valid.
	/* This message is not true any more.
	if vsClass.DeletionPolicy != snapshotv1api.VolumeSnapshotContentRetain {
		p.log.Warnf("DeletionPolicy on VolumeSnapshotClass %s is not %s; Deletion of VolumeSnapshot objects will lead to deletion of snapshot in the storage provider.",
			vsClass.Name, snapshotv1api.VolumeSnapshotContentRetain)
	}
	*/

	// Craft the vs object to be created
	vs = &snapshotv1api.VolumeSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "cc-" + pvc.Name + "-",
			Namespace:    pvc.Namespace,
			Labels:       vsLabels,
		},
		Spec: snapshotv1api.VolumeSnapshotSpec{
			Source: snapshotv1api.VolumeSnapshotSource{
				PersistentVolumeClaimName: &pvc.Name,
			},
			VolumeSnapshotClassName: &vsClass.Name,
		},
	}

	if err := p.crClient.Create(context.TODO(), vs); err != nil {
		*snapshotStateMessage = "error creating volume snapshot"
		*snapshotState = "error"
		newErr := errors.Wrapf(err, *snapshotStateMessage)
		p.log.Error(newErr.Error())
		return nil, nil, false, errors.Wrapf(
			err, "error creating volume snapshot",
		)
	}
	p.log.Infof(
		"Created VolumeSnapshot %s",
		fmt.Sprintf("%s/%s", vs.Namespace, vs.Name),
	)

	return vs, storageClass, false, nil
}

// Execute recognizes PVCs backed by volumes provisioned by CSI drivers
// with VolumeSnapshotting capability and creates snapshots of the
// underlying PVs by creating VolumeSnapshot CSI API objects that will
// trigger the CSI driver to perform the snapshot operation on the volume.
func (p *pvcBackupItemAction) Execute(
	item runtime.Unstructured,
	backup *velerov1api.Backup,
) (
	runtime.Unstructured,
	[]velero.ResourceIdentifier,
	string,
	[]velero.ResourceIdentifier,
	error,
) {
	p.log.Info("Starting PVCBackupItemAction")

	if valid := p.validateBackup(*backup); !valid {
		return item, nil, "", nil, nil
	}

	var pvc corev1api.PersistentVolumeClaim
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(
		item.UnstructuredContent(),
		&pvc,
	); err != nil {
		return nil, nil, "", nil, errors.WithStack(err)
	}

	// CBT reads a VM disk through KubeVirt whatever its volume, so it is recorded before the checks that need a CSI volume
	isCbtPvc, err := p.maybeRecordCbtPvc(&pvc, backup)
	if err != nil {
		return nil, nil, "", nil, err
	}

	if isCbtPvc {
		return item, nil, "", nil, nil
	}

	valid, item, pv, err := p.validatePVCandPV(
		pvc,
		item,
	)
	if !valid {
		if err != nil {
			return nil, nil, "", nil, err
		}
		return item, nil, "", nil, nil
	}

	var upd *snapshotv1api.VolumeSnapshot

	// catalogic variables
	var snapshotState string
	var snapshotStateMessage string
	defer func(err error) {
		uErr := catalogic.UpdateSnapshotProgress(&pvc, upd, nil, snapshotState, snapshotStateMessage, backup.Name, p.log)
		if uErr != nil {
			p.log.Error(err, "<SNAPSHOT PROGRESS UPDATE> Failed to update snapshot progress. Continuing...")
		}
	}(err)

	vs, storageClass, skip, err := p.createVolumeSnapshot(pv, pvc, backup, &snapshotState, &snapshotStateMessage)
	if err != nil {
		return nil, nil, "", nil, err
	}
	if skip {
		return item, nil, "", nil, nil
	}

	labels := map[string]string{
		velerov1api.VolumeSnapshotLabel: vs.Name,
		velerov1api.BackupNameLabel:     backup.Name,
		"cloudcasa-initial-volume-name": pvc.Spec.VolumeName,
	}

	if storageClass != nil {
		labels["cloudcasa-storage-class-provisioner"] = storageClass.Provisioner
	}

	if storageClass.Provisioner == "file.csi.azure.com" {
		catalogic.SetStaticAzureAnotation(&pvc, labels, storageClass, p.log)
	}

	annotations := labels
	annotations[velerov1api.VolumeNamespaceLabel] = vs.Name
	annotations[velerov1api.MustIncludeAdditionalItemAnnotation] = "true"

	var additionalItems []velero.ResourceIdentifier
	operationID := ""
	var itemToUpdate []velero.ResourceIdentifier

	if boolptr.IsSetToTrue(backup.Spec.SnapshotMoveData) {
		operationID = label.GetValidName(
			string(
				velerov1api.AsyncOperationIDPrefixDataUpload,
			) + string(backup.UID) + "." + string(pvc.UID),
		)
		dataUploadLog := p.log.WithFields(logrus.Fields{
			"Source PVC":     fmt.Sprintf("%s/%s", pvc.Namespace, pvc.Name),
			"VolumeSnapshot": fmt.Sprintf("%s/%s", vs.Namespace, vs.Name),
			"Operation ID":   operationID,
			"Backup":         backup.Name,
		})

		// Wait until VS associated VSC snapshot handle created before
		// returning with the Async operation for data mover.
		_, err := csi.WaitUntilVSCHandleIsReady(
			vs,
			p.snapshotClient,
			p.crClient,
			p.log,
			true,
			backup.Spec.CSISnapshotTimeout.Duration,
		)
		if err != nil {
			dataUploadLog.Errorf(
				"Fail to wait VolumeSnapshot turned to ReadyToUse: %s",
				err.Error(),
			)
			csi.CleanupVolumeSnapshot(vs, p.crClient, p.log)
			return nil, nil, "", nil, errors.WithStack(err)
		}

		dataUploadLog.Info("Starting data upload of backup")

		dataUpload, err := createDataUpload(
			context.Background(),
			backup,
			p.crClient,
			vs,
			&pvc,
			operationID,
		)
		if err != nil {
			dataUploadLog.WithError(err).Error("failed to submit DataUpload")

			// TODO: need to use DeleteVolumeSnapshotIfAny, after data mover
			// adopting the controller-runtime client.
			if deleteErr := p.crClient.Delete(context.TODO(), vs); deleteErr != nil {
				if !apierrors.IsNotFound(deleteErr) {
					dataUploadLog.WithError(deleteErr).Error("fail to delete VolumeSnapshot")
				}
			}

			// Return without modification to not fail the backup,
			// and the above error log makes the backup partially fail.
			return item, nil, "", nil, nil
		} else {
			itemToUpdate = []velero.ResourceIdentifier{
				{
					GroupResource: schema.GroupResource{
						Group:    "velero.io",
						Resource: "datauploads",
					},
					Namespace: dataUpload.Namespace,
					Name:      dataUpload.Name,
				},
			}
			// Set the DataUploadNameLabel, which is used for restore to
			// let CSI plugin check whether it should handle the volume.
			// If volume is CSI migration, PVC doesn't have the annotation.
			annotations[velerov1api.DataUploadNameAnnotation] = dataUpload.Namespace + "/" + dataUpload.Name

			dataUploadLog.Info("DataUpload is submitted successfully.")
		}
	} else {
		additionalItems = []velero.ResourceIdentifier{
			{
				GroupResource: kuberesource.VolumeSnapshots,
				Namespace:     vs.Namespace,
				Name:          vs.Name,
			},
		}
	}

	kubeutil.AddAnnotations(&pvc.ObjectMeta, annotations)
	kubeutil.AddLabels(&pvc.ObjectMeta, labels)

	p.log.Infof("Returning from PVCBackupItemAction with %d additionalItems to backup",
		len(additionalItems))
	for _, ai := range additionalItems {
		p.log.Debugf("%s: %s", ai.GroupResource.String(), ai.Name)
	}

	snapshotStateMessage = fmt.Sprintf("Waiting for CSI driver to reconcile volumesnapshot %s/%s", pvc.Namespace, pvc.Name)
	snapshotState = "pending"

	pvcMap, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&pvc)
	if err != nil {
		return nil, nil, "", nil, errors.WithStack(err)
	}

	return &unstructured.Unstructured{Object: pvcMap},
		additionalItems, operationID, itemToUpdate, nil
}

func (p *pvcBackupItemAction) Name() string {
	return "PVCBackupItemAction"
}

func (p *pvcBackupItemAction) Progress(
	operationID string,
	backup *velerov1api.Backup,
) (velero.OperationProgress, error) {
	progress := velero.OperationProgress{}
	if operationID == "" {
		return progress, biav2.InvalidOperationIDError(operationID)
	}

	dataUpload, err := getDataUpload(context.Background(), p.crClient, operationID)
	if err != nil {
		p.log.Errorf(
			"fail to get DataUpload for backup %s/%s by operation ID %s: %s",
			backup.Namespace, backup.Name, operationID, err.Error(),
		)
		return progress, err
	}
	if dataUpload.Status.Phase == velerov2alpha1.DataUploadPhaseNew ||
		dataUpload.Status.Phase == "" {
		p.log.Debugf("DataUpload is still not processed yet. Skip progress update.")
		return progress, nil
	}

	progress.Description = string(dataUpload.Status.Phase)
	progress.OperationUnits = "Bytes"
	progress.NCompleted = dataUpload.Status.Progress.BytesDone
	progress.NTotal = dataUpload.Status.Progress.TotalBytes

	if dataUpload.Status.StartTimestamp != nil {
		progress.Started = dataUpload.Status.StartTimestamp.Time
	}

	if dataUpload.Status.CompletionTimestamp != nil {
		progress.Updated = dataUpload.Status.CompletionTimestamp.Time
	}

	if dataUpload.Status.Phase == velerov2alpha1.DataUploadPhaseCompleted {
		progress.Completed = true
	} else if dataUpload.Status.Phase == velerov2alpha1.DataUploadPhaseFailed {
		progress.Completed = true
		progress.Err = dataUpload.Status.Message
	} else if dataUpload.Status.Phase == velerov2alpha1.DataUploadPhaseCanceled {
		progress.Completed = true
		progress.Err = "DataUpload is canceled"
	}

	return progress, nil
}

func (p *pvcBackupItemAction) Cancel(operationID string, backup *velerov1api.Backup) error {
	if operationID == "" {
		return biav2.InvalidOperationIDError(operationID)
	}

	dataUpload, err := getDataUpload(context.Background(), p.crClient, operationID)
	if err != nil {
		p.log.Errorf(
			"fail to get DataUpload for backup %s/%s: %s",
			backup.Namespace, backup.Name, err.Error(),
		)
		return err
	}

	return cancelDataUpload(context.Background(), p.crClient, dataUpload)
}

func newDataUpload(
	backup *velerov1api.Backup,
	vs *snapshotv1api.VolumeSnapshot,
	pvc *corev1api.PersistentVolumeClaim,
	operationID string,
) *velerov2alpha1.DataUpload {
	dataUpload := &velerov2alpha1.DataUpload{
		TypeMeta: metav1.TypeMeta{
			APIVersion: velerov2alpha1.SchemeGroupVersion.String(),
			Kind:       "DataUpload",
		},
		ObjectMeta: metav1.ObjectMeta{
			Namespace:    backup.Namespace,
			GenerateName: backup.Name + "-",
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: velerov1api.SchemeGroupVersion.String(),
					Kind:       "Backup",
					Name:       backup.Name,
					UID:        backup.UID,
					Controller: boolptr.True(),
				},
			},
			Labels: map[string]string{
				velerov1api.BackupNameLabel:       label.GetValidName(backup.Name),
				velerov1api.BackupUIDLabel:        string(backup.UID),
				velerov1api.PVCUIDLabel:           string(pvc.UID),
				velerov1api.AsyncOperationIDLabel: operationID,
			},
		},
		Spec: velerov2alpha1.DataUploadSpec{
			SnapshotType: velerov2alpha1.SnapshotTypeCSI,
			CSISnapshot: &velerov2alpha1.CSISnapshotSpec{
				VolumeSnapshot: vs.Name,
				StorageClass:   *pvc.Spec.StorageClassName,
				SnapshotClass:  *vs.Spec.VolumeSnapshotClassName,
			},
			SourcePVC:             pvc.Name,
			DataMover:             backup.Spec.DataMover,
			BackupStorageLocation: backup.Spec.StorageLocation,
			SourceNamespace:       pvc.Namespace,
			OperationTimeout:      backup.Spec.CSISnapshotTimeout,
		},
	}

	if backup.Spec.UploaderConfig != nil &&
		backup.Spec.UploaderConfig.ParallelFilesUpload > 0 {
		dataUpload.Spec.DataMoverConfig = make(map[string]string)
		dataUpload.Spec.DataMoverConfig[uploaderUtil.ParallelFilesUpload] = fmt.Sprintf(
			"%d", backup.Spec.UploaderConfig.ParallelFilesUpload,
		)
	}

	return dataUpload
}

func createDataUpload(
	ctx context.Context,
	backup *velerov1api.Backup,
	crClient crclient.Client,
	vs *snapshotv1api.VolumeSnapshot,
	pvc *corev1api.PersistentVolumeClaim,
	operationID string,
) (*velerov2alpha1.DataUpload, error) {
	dataUpload := newDataUpload(backup, vs, pvc, operationID)

	err := crClient.Create(ctx, dataUpload)
	if err != nil {
		return nil, errors.Wrap(err, "fail to create DataUpload CR")
	}

	return dataUpload, err
}

func getDataUpload(
	ctx context.Context,
	crClient crclient.Client,
	operationID string,
) (*velerov2alpha1.DataUpload, error) {
	dataUploadList := new(velerov2alpha1.DataUploadList)
	err := crClient.List(ctx, dataUploadList, &crclient.ListOptions{
		LabelSelector: labels.SelectorFromSet(
			map[string]string{velerov1api.AsyncOperationIDLabel: operationID},
		),
	})
	if err != nil {
		return nil, errors.Wrapf(err, "error to list DataUpload")
	}

	if len(dataUploadList.Items) == 0 {
		return nil, errors.Errorf("not found DataUpload for operationID %s", operationID)
	}

	if len(dataUploadList.Items) > 1 {
		return nil, errors.Errorf("more than one DataUpload found operationID %s", operationID)
	}

	return &dataUploadList.Items[0], nil
}

func cancelDataUpload(
	ctx context.Context,
	crClient crclient.Client,
	dataUpload *velerov2alpha1.DataUpload,
) error {
	updatedDataUpload := dataUpload.DeepCopy()
	updatedDataUpload.Spec.Cancel = true

	err := crClient.Patch(ctx, updatedDataUpload, crclient.MergeFrom(dataUpload))
	if err != nil {
		return errors.Wrap(err, "error patch DataUpload")
	}

	return nil
}

func NewPvcBackupItemAction(f client.Factory) plugincommon.HandlerInitializer {
	return func(logger logrus.FieldLogger) (interface{}, error) {
		crClient, err := f.KubebuilderClient()
		if err != nil {
			return nil, errors.WithStack(err)
		}

		clientConfig, err := f.ClientConfig()
		if err != nil {
			return nil, errors.WithStack(err)
		}

		snapshotClientset, err := snapshotterclientset.NewForConfig(clientConfig)
		if err != nil {
			return nil, errors.WithStack(err)
		}

		return &pvcBackupItemAction{
			log:            logger,
			crClient:       crClient,
			snapshotClient: snapshotClientset.SnapshotV1(),
		}, nil
	}
}

func (p *pvcBackupItemAction) shouldSkipSnapshot(pvc *corev1api.PersistentVolumeClaim, pvName string, provisioner string,
	backup *velerov1api.Backup) (bool, error) {

	jobID := backup.Name
	config, err := catalogic.GetPluginConfig(jobID, p.log)
	if err != nil {
		return false, errors.Wrap(err, "error getting plugin config")
	}

	var setBackupMethod string
	var isBackupMethodSet bool
	var storageClassName string

	if pvc.Spec.StorageClassName != nil {
		storageClassName = *pvc.Spec.StorageClassName
		setBackupMethod, isBackupMethodSet = config.StorageClassBackupMethodMap[storageClassName]
	}

	annotations := pvc.GetAnnotations()
	if backupMethod, found := annotations["cloudcasa.io/backup-method"]; found {
		backupMethod = strings.ToUpper(strings.TrimSpace(backupMethod))
		if slices.Contains([]string{"SNAPSHOT", "LIVE_FROM_PVC", "LIVE_FROM_HOST_POD_VOL", "LIVE", "SKIP"}, backupMethod) {
			setBackupMethod = backupMethod
			isBackupMethodSet = true
		} else {
			p.log.Infof("Ignoring invalid backup method %s for PVC %s/%s", backupMethod, pvc.Namespace, pvc.Name)
		}
	}

	if isBackupMethodSet {
		if setBackupMethod == "SNAPSHOT" {
			return false, nil
		}

		if setBackupMethod == "SKIP" {
			p.log.Infof("Skipping snapshot of PVC %s/%s because backupMethod is set to SKIP", pvc.Namespace, pvc.Name)
			return true, nil
		}

		if strings.HasPrefix(setBackupMethod, "LIVE") {
			p.log.Infof("Skipping snapshot of PVC %s/%s with storage class %s and backup method %s", pvc.Namespace, pvc.Name,
				storageClassName, setBackupMethod)
			return true, nil
		}
	}

	// Skip snapshot for Azure Files NFS volumes
	if provisioner == "file.csi.azure.com" && storageClassName != "" {
		// Get the StorageClass to find the "protocol" parameter
		storageClass := &storagev1api.StorageClass{}
		if err := p.crClient.Get(context.TODO(), crclient.ObjectKey{Name: storageClassName}, storageClass); err != nil {
			return false, errors.Wrapf(err, "error getting StorageClass %s for PVC %s/%s", storageClassName, pvc.Namespace, pvc.Name)
		}
		if storageClass.Parameters != nil {
			if protocol, exists := storageClass.Parameters["protocol"]; exists && protocol == "nfs" {
				p.log.Infof("Skipping snapshot of PVC %s/%s with NFS protocol as it will be backed up LIVE", pvc.Namespace, pvc.Name)
				return true, nil
			}
		}
	}

	for _, driver := range liveCopyDrivers {
		if provisioner == driver {
			p.log.Infof("PVC %s/%s, associated PV %s with provisioner %s is not supported for snapshotting", pvc.Namespace, pvc.Name,
				pvName, provisioner)
			return true, nil
		}
	}

	if !config.SnapshotWherePossible {
		p.log.Infof("Skipping snapshot of PVC %s/%s because SnapshotWherePossible is false", pvc.Namespace, pvc.Name)
		return true, nil
	}

	return false, nil
}

// maybeRecordCbtPvc records the PVC in its VM's entry when it backs a disk of a VM that CBT backs up, and tells whether
// it does
func (p *pvcBackupItemAction) maybeRecordCbtPvc(pvc *corev1api.PersistentVolumeClaim, backup *velerov1api.Backup) (
	bool, error) {

	jobID := backup.Name
	config, err := catalogic.GetPluginConfig(jobID, p.log)
	if err != nil {
		return false, errors.Wrap(err, "error getting plugin config")
	}

	if !config.KubevirtCbtEnabled {
		return false, nil
	}

	cbtPvcVmNames, err := p.listCbtVmPvcs(context.Background(), jobID, pvc.Namespace, config.KubevirtOfflineCbtEnabled)
	if err != nil {
		return false, err
	}

	vmName, found := cbtPvcVmNames[pvc.Name]
	if !found {
		return false, nil
	}

	if err := kubevirtutil.KubeVirtVMCbtPvcOp(p.log, vmName, pvc.Namespace, pvc.Name, backup, p.crClient); err != nil {
		return false, err
	}

	p.log.Infof("Skipping snapshot of PVC %s/%s because it is a KubeVirt VM disk backed up using CBT",
		pvc.Namespace, pvc.Name)
	return true, nil
}

// listCbtVmPvcs returns the PVC names that back a disk of a KubeVirt VM that has CBT enabled, each with its VM's name,
// of a stopped VM only when offlineCbtEnabled is set
func (p *pvcBackupItemAction) listCbtVmPvcs(ctx context.Context, jobID string, namespace string,
	offlineCbtEnabled bool) (map[string]string, error) {

	p.cbtVmPvcsCacheMutex.Lock()
	defer p.cbtVmPvcsCacheMutex.Unlock()

	cacheKey := fmt.Sprintf("%s/%s", jobID, namespace)

	if p.cbtVmPvcsCache != nil {
		for key, entry := range p.cbtVmPvcsCache {
			cacheExpiration := entry.created.Add(time.Hour)
			if time.Now().After(cacheExpiration) {
				delete(p.cbtVmPvcsCache, key)
			}
		}

		if entry, found := p.cbtVmPvcsCache[cacheKey]; found {
			return entry.pvcVmNames, nil
		}
	} else {
		p.cbtVmPvcsCache = make(map[string]cbtVmPvcsCacheEntry)
	}

	pvcVmNames, err := kubevirtutil.ListCbtVmPvcs(ctx, p.crClient, namespace, offlineCbtEnabled)
	if err != nil {
		return nil, errors.Wrapf(err, "error listing CBT-enabled KubeVirt VM disks in namespace %s", namespace)
	}

	p.cbtVmPvcsCache[cacheKey] = cbtVmPvcsCacheEntry{
		pvcVmNames: pvcVmNames,
		created:    time.Now(),
	}

	return pvcVmNames, nil
}
