package reconciler

// U5 of the KEP-6058 test plan (T17). Local only: copied into a worktree at
// fd5b0cb47e, never committed to the PR branch, never pushed. It counts how
// much reconstruct_volume_operations_total rises for ONE volume that is both
// staged (global mount) and still has its pod directory.

import (
	"os"
	"path/filepath"
	"testing"

	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	basemetrics "k8s.io/component-base/metrics"
	metricstestutil "k8s.io/component-base/metrics/testutil"
	"k8s.io/klog/v2/ktesting"
	"k8s.io/kubernetes/pkg/features"
	volmetrics "k8s.io/kubernetes/pkg/kubelet/volumemanager/metrics"
	"k8s.io/kubernetes/pkg/volume"
)

func TestZZMetricaUnaVezR(t *testing.T) {
	for _, gate := range []bool{true, false} {
		name := "gate-off"
		if gate {
			name = "gate-on"
		}
		t.Run(name, func(t *testing.T) {
			logger, _ := ktesting.NewTestContext(t)
			featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.CSIGlobalMountReconstruction, gate)
			basemetrics.NewKubeRegistry().MustRegister(volmetrics.ReconstructVolumeOperationsTotal)

			kubeletDir := t.TempDir()
			podVolumeDir := filepath.Join(kubeletDir, "pods", "pod1", "volumes", "fake-plugin", "fake-device1")
			if err := os.MkdirAll(podVolumeDir, 0o755); err != nil {
				t.Fatalf("setup pod volume dir: %v", err)
			}
			rc, fakePlugin := getReconciler(kubeletDir, t, []string{podVolumeDir}, nil)
			rcInstance := rc.(*reconciler)
			fakePlugin.GlobalVolumes = []volume.GlobalVolume{stagedVolume("fake-device1", "fake-device1")}

			before, err := metricstestutil.GetCounterMetricValue(volmetrics.ReconstructVolumeOperationsTotal)
			if err != nil {
				t.Fatalf("before: %v", err)
			}
			rcInstance.reconstructVolumes(logger)
			after, err := metricstestutil.GetCounterMetricValue(volmetrics.ReconstructVolumeOperationsTotal)
			if err != nil {
				t.Fatalf("after: %v", err)
			}
			t.Logf("U5r %s: reconstruct_volume_operations_total rose by %v for one volume", name, after-before)
			if after-before != 1 {
				t.Errorf("rose by %v, want 1", after-before)
			}
		})
	}
}
