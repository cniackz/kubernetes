/*
Copyright 2026 The Kubernetes Authors.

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

package reconciler

import (
	"testing"

	"k8s.io/klog/v2/ktesting"
	mount "k8s.io/mount-utils"
)

const (
	postponePodsDir   = "/var/lib/kubelet/pods"
	postponeStagePath = "/var/lib/kubelet/plugins/kubernetes.io/csi/rbd.csi.ceph.com/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855/globalmount"
	postponeDevice    = "/dev/rbd0"
)

// TestDeviceStillBoundInPod covers the postpone guard's decision: unstaging a
// reconstructed global mount must wait while a pod still holds a live bind mount
// of the same device, including when the pod binds a subdirectory of the staged
// filesystem (as ceph-csi RBD does with fscrypt), which is not a mount reference
// of the stage path but shares its device.
func TestDeviceStillBoundInPod(t *testing.T) {
	logger, _ := ktesting.NewTestContext(t)

	stage := mount.MountPoint{Device: postponeDevice, Path: postponeStagePath}
	podMount := mount.MountPoint{Device: postponeDevice, Path: postponePodsDir + "/1111/volumes/kubernetes.io~csi/pvc-abc/mount"}
	// fscrypt/subdirectory publish: the pod binds a subdirectory of the staged
	// filesystem, so its path is not a mount reference of the stage path, but it
	// carries the same device.
	podSubdirMount := mount.MountPoint{Device: postponeDevice, Path: postponePodsDir + "/2222/volumes/kubernetes.io~csi/pvc-abc/mount"}
	otherDevicePod := mount.MountPoint{Device: "/dev/rbd1", Path: postponePodsDir + "/3333/volumes/kubernetes.io~csi/pvc-other/mount"}
	sameDeviceOutsidePods := mount.MountPoint{Device: postponeDevice, Path: "/var/lib/kubelet/plugins/some/other/mount"}

	tests := []struct {
		name       string
		mounts     []mount.MountPoint
		devicePath string
		want       bool
	}{
		{
			name:       "a pod still bind mounts the staged device",
			mounts:     []mount.MountPoint{stage, podMount},
			devicePath: postponeStagePath,
			want:       true,
		},
		{
			name:       "a pod binds a subdirectory of the staged filesystem, same device",
			mounts:     []mount.MountPoint{stage, podSubdirMount},
			devicePath: postponeStagePath,
			want:       true,
		},
		{
			name:       "no pod binds the staged device",
			mounts:     []mount.MountPoint{stage},
			devicePath: postponeStagePath,
			want:       false,
		},
		{
			name:       "only another volume's device is bound in a pod",
			mounts:     []mount.MountPoint{stage, otherDevicePod},
			devicePath: postponeStagePath,
			want:       false,
		},
		{
			name:       "a mount of the same device outside the pods directory is ignored",
			mounts:     []mount.MountPoint{stage, sameDeviceOutsidePods},
			devicePath: postponeStagePath,
			want:       false,
		},
		{
			name:       "the stage path is not mounted",
			mounts:     []mount.MountPoint{podMount},
			devicePath: postponeStagePath,
			want:       false,
		},
		{
			name:       "empty device mount path",
			mounts:     []mount.MountPoint{stage, podMount},
			devicePath: "",
			want:       false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rc := &reconciler{
				mounter:        mount.NewFakeMounter(tc.mounts),
				kubeletPodsDir: postponePodsDir,
			}
			if got := rc.deviceStillBoundInPod(logger, tc.devicePath); got != tc.want {
				t.Errorf("deviceStillBoundInPod(%q) = %v, want %v", tc.devicePath, got, tc.want)
			}
		})
	}
}
