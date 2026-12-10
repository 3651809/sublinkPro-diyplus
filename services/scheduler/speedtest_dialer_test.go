package scheduler

import (
	"testing"

	"sublink/constants"
	"sublink/models"
)

func TestResolveCheckDialerModes(t *testing.T) {
	nodes := []models.Node{
		{ID: 1, Name: "HK-Slow", LinkName: "HK-Slow", Link: "ss://slow", DelayTime: 80, DelayStatus: constants.StatusSuccess, Speed: 10},
		{ID: 2, Name: "HK-Fast", LinkName: "HK-Fast", Link: "ss://fast", DelayTime: 20, DelayStatus: constants.StatusSuccess, Speed: 5},
		{ID: 3, Name: "Relayed-Node", LinkName: "Relayed-Node", Link: "ss://relayed", DelayTime: 10, DelayStatus: constants.StatusSuccess, DialerProxyName: "HK-Fast"},
		{ID: 4, Name: "SG-Target", LinkName: "SG-Target", Link: "ss://sg"},
	}

	// force_best 应跳过已有前置的节点(#3)和目标自身，选择延迟最低的直连节点(#2)
	cfgForce := &SpeedTestConfig{DialerMode: models.CheckDialerModeForceBest}
	name, link := resolveCheckDialerForNode(nodes[3], cfgForce, nodes, nil)
	if name != "HK-Fast" || link != "ss://fast" {
		t.Fatalf("force_best picked (%q, %q), want (HK-Fast, ss://fast)", name, link)
	}

	// 目标节点本身就是最快节点时不应自环
	selfName, selfLink := resolveCheckDialerForNode(nodes[1], cfgForce, nodes, nil)
	if selfName != "HK-Slow" || selfLink != "ss://slow" {
		t.Fatalf("force_best for HK-Fast picked (%q, %q), want (HK-Slow, ss://slow)", selfName, selfLink)
	}

	// specified 模式应使用指定前置，但避免自环
	cfgSpec := &SpeedTestConfig{DialerMode: models.CheckDialerModeSpecified, DialerProxyName: "HK-Slow"}
	specName, specLink := resolveCheckDialerForNode(nodes[3], cfgSpec, nodes, &nodes[0])
	if specName != "HK-Slow" || specLink != "ss://slow" {
		t.Fatalf("specified picked (%q, %q), want (HK-Slow, ss://slow)", specName, specLink)
	}
	selfSpecName, _ := resolveCheckDialerForNode(nodes[0], cfgSpec, nodes, &nodes[0])
	if selfSpecName != "" {
		t.Fatalf("expected specified dialer not to self-dial, got %q", selfSpecName)
	}
}

func TestResolveFallbackBestDialerPrefersLivePhase1Winners(t *testing.T) {
	cached := []models.Node{
		{ID: 1, Name: "Cached-Fast", LinkName: "Cached-Fast", Link: "ss://cached", DelayTime: 15, DelayStatus: constants.StatusSuccess},
	}
	winners := []nodeCheckResult{
		{node: models.Node{ID: 2, Name: "Live-Slower", LinkName: "Live-Slower", Link: "ss://live2"}, latency: 45},
		{node: models.Node{ID: 3, Name: "Live-Fastest", LinkName: "Live-Fastest", Link: "ss://live3"}, latency: 18},
	}
	target := models.Node{ID: 4, Name: "Unreachable-Landing", LinkName: "Unreachable-Landing", Link: "ss://sg"}

	name, link := resolveFallbackBestDialer(winners, cached, target)
	if name != "Live-Fastest" || link != "ss://live3" {
		t.Fatalf("fallback picked (%q, %q), want (Live-Fastest, ss://live3)", name, link)
	}

	// 无本轮直连成功节点时，应回退到缓存中的历史最优可用节点
	name2, link2 := resolveFallbackBestDialer(nil, cached, target)
	if name2 != "Cached-Fast" || link2 != "ss://cached" {
		t.Fatalf("cached fallback picked (%q, %q), want (Cached-Fast, ss://cached)", name2, link2)
	}
}
