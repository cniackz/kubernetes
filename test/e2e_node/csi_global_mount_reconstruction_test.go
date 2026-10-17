//go:build linux

/*
Copyright The Kubernetes Authors.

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

package e2enode

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/grpc"

	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	registerapi "k8s.io/kubelet/pkg/apis/pluginregistration/v1"
	"k8s.io/kubernetes/pkg/features"
	kubeletconfig "k8s.io/kubernetes/pkg/kubelet/apis/config"
	"k8s.io/kubernetes/test/e2e/framework"
	e2epod "k8s.io/kubernetes/test/e2e/framework/pod"
	"k8s.io/kubernetes/test/e2e_node/services"
	imageutils "k8s.io/kubernetes/test/utils/image"
	"k8s.io/mount-utils"
	admissionapi "k8s.io/pod-security-admission/api"
	"k8s.io/utils/ptr"
)

// reconDriverName is the CSI driver the tests below register with kubelet.
// It runs inside the test process, because node e2e has no controller manager
// and no CSI sidecars, and it stages for real: NodeStageVolume mounts a tmpfs
// on the global mount and NodePublishVolume bind mounts it into the pod. A
// driver that stages nothing, like csi-driver-host-path, leaves no global
// mount for kubelet to find.
const reconDriverName = "global-mount-recon.csi.e2e-node.k8s.io"

var _ = SIGDescribe("CSI global mount reconstruction", framework.WithSerial(), framework.WithFeatureGate(features.CSIGlobalMountReconstruction), func() {
	f := framework.NewDefaultFramework("csi-global-mount-recon")
	f.NamespacePodSecurityLevel = admissionapi.LevelBaseline

	tempSetCurrentKubeletConfig(f, func(ctx context.Context, initialConfig *kubeletconfig.KubeletConfiguration) {
		if initialConfig.FeatureGates == nil {
			initialConfig.FeatureGates = map[string]bool{}
		}
		initialConfig.FeatureGates[string(features.CSIGlobalMountReconstruction)] = true
	})

	var driver *reconDriver
	ginkgo.BeforeEach(func(ctx context.Context) {
		driver = startReconDriver(ctx, f)
	})

	ginkgo.It("should unstage a volume whose pod volume data is unreadable after a kubelet restart", func(ctx context.Context) {
		pod, stagingPath, targetPath := runPodWithReconVolume(ctx, f, driver)

		startKubelet := mustStopKubelet(ctx, f)
		deletePodNow(ctx, f, pod)
		// The pod's vol_data.json is how reconstruction finds the volume. With
		// it unreadable, the only record left of the staged volume is the global
		// mount the pod's mount was bound from.
		volData := filepath.Join(filepath.Dir(targetPath), "vol_data.json")
		framework.ExpectNoError(os.WriteFile(volData, []byte("{"), 0o640))
		mark := driver.callCount()
		startKubelet(ctx)

		ginkgo.By("waiting for kubelet to unpublish and then unstage the volume")
		gomega.Eventually(ctx, func() []string { return driver.callsSince(mark) }).
			WithTimeout(2 * time.Minute).WithPolling(time.Second).
			Should(gomega.Equal([]string{"NodeUnpublishVolume", "NodeUnstageVolume"}))
		expectNotMounted(stagingPath)
		expectNotMounted(targetPath)
	})

	ginkgo.It("should unstage a global mount no pod refers to after a kubelet restart", func(ctx context.Context) {
		pod, stagingPath, targetPath := runPodWithReconVolume(ctx, f, driver)

		startKubelet := mustStopKubelet(ctx, f)
		deletePodNow(ctx, f, pod)
		// What is left on a node when kubelet stops between NodeUnpublishVolume
		// and NodeUnstageVolume: the pod and its directory are gone, and only
		// the global mount remains.
		removePodSandboxes(ctx, pod)
		removePodDir(pod)
		expectMounted(stagingPath)
		expectNotMounted(targetPath)
		mark := driver.callCount()
		startKubelet(ctx)

		ginkgo.By("waiting for kubelet to unstage the volume")
		gomega.Eventually(ctx, func() []string { return driver.callsSince(mark) }).
			WithTimeout(2 * time.Minute).WithPolling(time.Second).
			Should(gomega.Equal([]string{"NodeUnstageVolume"}))
		expectNotMounted(stagingPath)
	})
})

// runPodWithReconVolume starts a pod using a volume of the in-process driver,
// and returns it with the volume's staging and target paths as kubelet passed
// them to the driver.
func runPodWithReconVolume(ctx context.Context, f *framework.Framework, driver *reconDriver) (*v1.Pod, string, string) {
	ginkgo.By("creating a volume of the in-process CSI driver")
	pvc := createBoundReconClaim(ctx, f)

	ginkgo.By("starting a pod that uses it")
	pod := e2epod.NewPodClient(f).CreateSync(ctx, &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "recon-" + f.UniqueName},
		Spec: v1.PodSpec{
			AutomountServiceAccountToken: ptr.To(false),
			Containers: []v1.Container{{
				Name:         "c",
				Image:        imageutils.GetE2EImage(imageutils.BusyBox),
				Command:      []string{"sh", "-c", "sleep 3600"},
				VolumeMounts: []v1.VolumeMount{{Name: "vol", MountPath: "/data"}},
			}},
			Volumes: []v1.Volume{{
				Name: "vol",
				VolumeSource: v1.VolumeSource{
					PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}},
		},
	})

	stagingPath, targetPath := driver.paths()
	gomega.Expect(stagingPath).To(gomega.HaveSuffix("/globalmount"))
	gomega.Expect(targetPath).To(gomega.HavePrefix(filepath.Join(services.KubeletRootDirectory, "pods", string(pod.UID))))
	// The rest of the test depends on the global mount being a real mount.
	expectMounted(stagingPath)
	expectMounted(targetPath)
	return pod, stagingPath, targetPath
}

// createBoundReconClaim creates a PersistentVolume of the in-process driver
// and a claim bound to it. Node e2e runs no controller manager, so the test
// does the binding itself.
func createBoundReconClaim(ctx context.Context, f *framework.Framework) *v1.PersistentVolumeClaim {
	cs := f.ClientSet
	size := resource.MustParse("1Mi")
	name := "recon-" + f.UniqueName

	pvc, err := cs.CoreV1().PersistentVolumeClaims(f.Namespace.Name).Create(ctx, &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1.PersistentVolumeClaimSpec{
			AccessModes:      []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
			Resources:        v1.VolumeResourceRequirements{Requests: v1.ResourceList{v1.ResourceStorage: size}},
			StorageClassName: ptr.To(""),
			VolumeName:       name,
		},
	}, metav1.CreateOptions{})
	framework.ExpectNoError(err)

	pv, err := cs.CoreV1().PersistentVolumes().Create(ctx, &v1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1.PersistentVolumeSpec{
			AccessModes:                   []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
			Capacity:                      v1.ResourceList{v1.ResourceStorage: size},
			PersistentVolumeReclaimPolicy: v1.PersistentVolumeReclaimRetain,
			ClaimRef:                      &v1.ObjectReference{Namespace: pvc.Namespace, Name: pvc.Name, UID: pvc.UID},
			PersistentVolumeSource: v1.PersistentVolumeSource{
				CSI: &v1.CSIPersistentVolumeSource{Driver: reconDriverName, VolumeHandle: "vol-" + f.UniqueName},
			},
		},
	}, metav1.CreateOptions{})
	framework.ExpectNoError(err)
	ginkgo.DeferCleanup(framework.IgnoreNotFound(cs.CoreV1().PersistentVolumes().Delete), pv.Name, metav1.DeleteOptions{})

	pv.Status.Phase = v1.VolumeBound
	_, err = cs.CoreV1().PersistentVolumes().UpdateStatus(ctx, pv, metav1.UpdateOptions{})
	framework.ExpectNoError(err)
	pvc.Status.Phase = v1.ClaimBound
	pvc.Status.AccessModes = pvc.Spec.AccessModes
	pvc.Status.Capacity = v1.ResourceList{v1.ResourceStorage: size}
	pvc, err = cs.CoreV1().PersistentVolumeClaims(pvc.Namespace).UpdateStatus(ctx, pvc, metav1.UpdateOptions{})
	framework.ExpectNoError(err)
	return pvc
}

// deletePodNow deletes the pod from the API server while kubelet is stopped,
// so that kubelet finds only what is left on disk when it starts again.
func deletePodNow(ctx context.Context, f *framework.Framework, pod *v1.Pod) {
	ginkgo.By("deleting the pod while kubelet is stopped")
	err := f.ClientSet.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, *metav1.NewDeleteOptions(0))
	framework.ExpectNoError(err)
}

// removePodSandboxes stops and removes the pod's sandboxes, as a node reboot
// or a container runtime restart would.
func removePodSandboxes(ctx context.Context, pod *v1.Pod) {
	rs, _, err := getCRIClient(ctx)
	framework.ExpectNoError(err)
	sandboxes, err := rs.ListPodSandbox(ctx, &runtimeapi.PodSandboxFilter{
		LabelSelector: map[string]string{"io.kubernetes.pod.uid": string(pod.UID)},
	})
	framework.ExpectNoError(err)
	for _, s := range sandboxes {
		framework.ExpectNoError(rs.StopPodSandbox(ctx, s.Id))
		framework.ExpectNoError(rs.RemovePodSandbox(ctx, s.Id))
	}
}

// removePodDir unmounts everything under the pod's directory and removes it.
func removePodDir(pod *v1.Pod) {
	podDir := filepath.Join(services.KubeletRootDirectory, "pods", string(pod.UID))
	mounter := mount.New("")
	mps, err := mounter.List()
	framework.ExpectNoError(err)
	var under []string
	for _, mp := range mps {
		if strings.HasPrefix(mp.Path, podDir+"/") {
			under = append(under, mp.Path)
		}
	}
	// Deepest first, so that no mount hides another one.
	sort.Sort(sort.Reverse(sort.StringSlice(under)))
	for _, p := range under {
		framework.ExpectNoError(mounter.Unmount(p))
	}
	framework.ExpectNoError(os.RemoveAll(podDir))
}

func isMountPoint(path string) bool {
	mps, err := mount.New("").List()
	framework.ExpectNoError(err)
	return slices.ContainsFunc(mps, func(mp mount.MountPoint) bool { return mp.Path == path })
}

func expectMounted(path string) {
	gomega.Expect(isMountPoint(path)).To(gomega.BeTrueBecause("%s should be a mount point", path))
}

func expectNotMounted(path string) {
	gomega.Expect(isMountPoint(path)).To(gomega.BeFalseBecause("%s should not be a mount point", path))
}

// reconDriver is a CSI node plugin that records the calls kubelet makes to it.
type reconDriver struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedNodeServer

	nodeName string
	mounter  mount.Interface

	mu          sync.Mutex
	calls       []string
	stagingPath string
	targetPath  string
}

// startReconDriver serves the driver and its registration socket, registers
// the CSIDriver object, and waits for kubelet to register the plugin.
func startReconDriver(ctx context.Context, f *framework.Framework) *reconDriver {
	d := &reconDriver{nodeName: framework.TestContext.NodeName, mounter: mount.New("")}

	_, err := f.ClientSet.StorageV1().CSIDrivers().Create(ctx, &storagev1.CSIDriver{
		ObjectMeta: metav1.ObjectMeta{Name: reconDriverName},
		// No controller manager runs in node e2e, so nothing would attach.
		Spec: storagev1.CSIDriverSpec{AttachRequired: ptr.To(false)},
	}, metav1.CreateOptions{})
	framework.ExpectNoError(err)
	ginkgo.DeferCleanup(framework.IgnoreNotFound(f.ClientSet.StorageV1().CSIDrivers().Delete), reconDriverName, metav1.DeleteOptions{})

	pluginDir := filepath.Join(services.KubeletRootDirectory, "plugins", reconDriverName)
	endpoint := filepath.Join(pluginDir, "csi.sock")
	csiServer := grpc.NewServer()
	csi.RegisterIdentityServer(csiServer, d)
	csi.RegisterNodeServer(csiServer, d)
	serveUnix(csiServer, endpoint)

	regServer := grpc.NewServer()
	registerapi.RegisterRegistrationServer(regServer, &reconRegistration{endpoint: endpoint})
	serveUnix(regServer, filepath.Join(services.KubeletRootDirectory, "plugins_registry", reconDriverName+"-reg.sock"))
	ginkgo.DeferCleanup(os.RemoveAll, pluginDir)

	ginkgo.By("waiting for kubelet to register the in-process CSI driver")
	gomega.Eventually(ctx, func(ctx context.Context) ([]string, error) {
		n, err := f.ClientSet.StorageV1().CSINodes().Get(ctx, d.nodeName, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		var names []string
		for _, drv := range n.Spec.Drivers {
			names = append(names, drv.Name)
		}
		return names, nil
	}).WithTimeout(2 * time.Minute).Should(gomega.ContainElement(reconDriverName))
	return d
}

// serveUnix serves s on a unix socket at path until the test ends.
func serveUnix(s *grpc.Server, path string) {
	framework.ExpectNoError(os.MkdirAll(filepath.Dir(path), 0o750))
	_ = os.Remove(path)
	l, err := net.Listen("unix", path)
	framework.ExpectNoError(err)
	go func() { _ = s.Serve(l) }()
	ginkgo.DeferCleanup(func() {
		s.Stop()
		_ = os.Remove(path)
	})
}

func (d *reconDriver) record(call string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, call)
}

func (d *reconDriver) callCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.calls)
}

func (d *reconDriver) callsSince(n int) []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.calls[n:])
}

func (d *reconDriver) paths() (string, string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.stagingPath, d.targetPath
}

func (d *reconDriver) GetPluginInfo(context.Context, *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	return &csi.GetPluginInfoResponse{Name: reconDriverName, VendorVersion: "0.1.0"}, nil
}

func (d *reconDriver) GetPluginCapabilities(context.Context, *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	return &csi.GetPluginCapabilitiesResponse{}, nil
}

func (d *reconDriver) Probe(context.Context, *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	return &csi.ProbeResponse{}, nil
}

func (d *reconDriver) NodeGetInfo(context.Context, *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	return &csi.NodeGetInfoResponse{NodeId: d.nodeName}, nil
}

func (d *reconDriver) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	return &csi.NodeGetCapabilitiesResponse{Capabilities: []*csi.NodeServiceCapability{{
		Type: &csi.NodeServiceCapability_Rpc{Rpc: &csi.NodeServiceCapability_RPC{Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME}},
	}}}, nil
}

func (d *reconDriver) NodeStageVolume(_ context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	d.record("NodeStageVolume")
	path := req.GetStagingTargetPath()
	if err := os.MkdirAll(path, 0o750); err != nil {
		return nil, err
	}
	if notMnt, err := d.mounter.IsLikelyNotMountPoint(path); err != nil || notMnt {
		if err := d.mounter.Mount("tmpfs", path, "tmpfs", []string{"size=1m"}); err != nil {
			return nil, err
		}
	}
	d.mu.Lock()
	d.stagingPath = path
	d.mu.Unlock()
	return &csi.NodeStageVolumeResponse{}, nil
}

func (d *reconDriver) NodeUnstageVolume(_ context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	d.record("NodeUnstageVolume")
	// Kubelet created the directory and removes it once this returns.
	path := req.GetStagingTargetPath()
	if notMnt, err := d.mounter.IsLikelyNotMountPoint(path); err == nil && !notMnt {
		if err := d.mounter.Unmount(path); err != nil {
			return nil, err
		}
	}
	return &csi.NodeUnstageVolumeResponse{}, nil
}

func (d *reconDriver) NodePublishVolume(_ context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	d.record("NodePublishVolume")
	target := req.GetTargetPath()
	if err := os.MkdirAll(target, 0o750); err != nil {
		return nil, err
	}
	if notMnt, err := d.mounter.IsLikelyNotMountPoint(target); err != nil || notMnt {
		if err := d.mounter.Mount(req.GetStagingTargetPath(), target, "", []string{"bind"}); err != nil {
			return nil, err
		}
	}
	d.mu.Lock()
	d.targetPath = target
	d.mu.Unlock()
	return &csi.NodePublishVolumeResponse{}, nil
}

func (d *reconDriver) NodeUnpublishVolume(_ context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	d.record("NodeUnpublishVolume")
	if err := mount.CleanupMountPoint(req.GetTargetPath(), d.mounter, false); err != nil {
		return nil, err
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

// reconRegistration answers kubelet's plugin watcher for the driver.
type reconRegistration struct {
	registerapi.UnimplementedRegistrationServer
	endpoint string
}

func (r *reconRegistration) GetInfo(context.Context, *registerapi.InfoRequest) (*registerapi.PluginInfo, error) {
	return &registerapi.PluginInfo{
		Type:              registerapi.CSIPlugin,
		Name:              reconDriverName,
		Endpoint:          r.endpoint,
		SupportedVersions: []string{"1.0.0"},
	}, nil
}

func (r *reconRegistration) NotifyRegistrationStatus(_ context.Context, status *registerapi.RegistrationStatus) (*registerapi.RegistrationStatusResponse, error) {
	if !status.PluginRegistered {
		framework.Logf("kubelet did not register %s: %s", reconDriverName, status.Error)
	}
	return &registerapi.RegistrationStatusResponse{}, nil
}
