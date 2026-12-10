package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"sublink/database"
	"sublink/internal/testutil"
	"sublink/models"
	"sublink/node/protocol"
	"sublink/utils"

	"github.com/gin-gonic/gin"
)

// setupNodeUpdateAPITestDB prepares an isolated database and caches for node update handler tests.
func setupNodeUpdateAPITestDB(t *testing.T) {
	t.Helper()

	oldDB := database.DB
	oldDialect := database.Dialect
	oldInitialized := database.IsInitialized
	db := testutil.OpenMemoryDB(t, "node_update_api_test")
	if err := db.AutoMigrate(&models.Node{}, &models.SystemSetting{}); err != nil {
		t.Fatalf("auto migrate node update tables: %v", err)
	}

	database.DB = db
	database.Dialect = database.DialectSQLite
	database.IsInitialized = false
	if err := models.InitNodeCache(); err != nil {
		t.Fatalf("init node cache: %v", err)
	}
	if err := models.InitSettingCache(); err != nil {
		t.Fatalf("init setting cache: %v", err)
	}

	t.Cleanup(func() {
		database.DB = oldDB
		database.Dialect = oldDialect
		database.IsInitialized = oldInitialized
		if oldDB != nil {
			_ = models.InitNodeCache()
			_ = models.InitSettingCache()
		}
		testutil.CloseDB(t, db)
	})
}

// TestNodeUpdatePreservesClashExtraWhenLinkUnchanged verifies that metadata-only
// edits keep retained Clash fields, while replacing the link clears stale fields.
func TestNodeUpdatePreservesClashExtraWhenLinkUnchanged(t *testing.T) {
	for _, tt := range []struct {
		name        string
		updatedLink func(original string) string
		wantExtra   string
	}{
		{
			name:        "metadata-only edit",
			updatedLink: func(original string) string { return original },
			wantExtra:   "smux:\n  enabled: true\n",
		},
		{
			name: "link replacement",
			updatedLink: func(string) string {
				return protocol.EncodeSSURL(protocol.Ss{
					Name:   "replacement-node",
					Server: "replacement.example.com",
					Port:   8443,
					Param: protocol.Param{
						Cipher:   "aes-256-gcm",
						Password: "password",
					},
				})
			},
			wantExtra: "",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			setupNodeUpdateAPITestDB(t)
			originalLink := protocol.EncodeSSURL(protocol.Ss{
				Name:   "source-node",
				Server: "edge.example.com",
				Port:   443,
				Param: protocol.Param{
					Cipher:   "aes-256-gcm",
					Password: "password",
				},
			})
			node := models.Node{
				Name:       "source-node",
				LinkName:   "source-node",
				NameMode:   models.NodeNameModeLink,
				Link:       originalLink,
				ClashExtra: "smux:\n  enabled: true\n",
				Protocol:   "ss",
			}
			if err := node.Add(); err != nil {
				t.Fatalf("add test node: %v", err)
			}

			updatedLink := tt.updatedLink(originalLink)
			form := url.Values{
				"oldname":         {node.Name},
				"oldlink":         {originalLink},
				"link":            {updatedLink},
				"name":            {"renamed-node"},
				"nameMode":        {models.NodeNameModeRemark},
				"dialerProxyName": {""},
				"group":           {"updated-group"},
			}
			recorder := httptest.NewRecorder()
			ginContext, _ := gin.CreateTestContext(recorder)
			ginContext.Request = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/nodes/update", strings.NewReader(form.Encode()))
			ginContext.Request.Header.Set("Content-Type", "application/x-www-form-urlencoded")

			NodeUpdadte(ginContext)
			if recorder.Code != http.StatusOK {
				t.Fatalf("update status = %d, body = %s", recorder.Code, recorder.Body.String())
			}

			var stored models.Node
			if err := database.DB.First(&stored, node.ID).Error; err != nil {
				t.Fatalf("reload updated node: %v", err)
			}
			if stored.ClashExtra != tt.wantExtra {
				t.Fatalf("ClashExtra = %q, want %q", stored.ClashExtra, tt.wantExtra)
			}
		})
	}
}

func performNodeAddFormRequest(t *testing.T, form url.Values) utils.Response {
	t.Helper()
	recorder := httptest.NewRecorder()
	ginContext, _ := gin.CreateTestContext(recorder)
	ginContext.Request = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/nodes/add", strings.NewReader(form.Encode()))
	ginContext.Request.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	NodeAdd(ginContext)
	if recorder.Code != http.StatusOK {
		t.Fatalf("add status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	var resp utils.Response
	if err := json.Unmarshal(recorder.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode add response: %v (body=%s)", err, recorder.Body.String())
	}
	return resp
}

func TestNodeAddDuplicateContentControlledBySystemSetting(t *testing.T) {
	setupNodeUpdateAPITestDB(t)

	baseLink := protocol.EncodeSSURL(protocol.Ss{
		Name:   "新加坡-直连",
		Server: "sg.example.com",
		Port:   443,
		Param: protocol.Param{
			Cipher:   "aes-256-gcm",
			Password: "password",
		},
	})

	// 1. 首次添加：新加坡-直连
	resp1 := performNodeAddFormRequest(t, url.Values{
		"link": {baseLink},
	})
	if resp1.Code != utils.SUCCESS {
		t.Fatalf("first add failed: %+v", resp1)
	}

	// 2. 默认关闭手动节点内容去重：传入相同原始链接 + 不同备注名称 + 不同前置代理，应允许添加成功
	resp2 := performNodeAddFormRequest(t, url.Values{
		"link":            {baseLink},
		"name":            {"新加坡-中转"},
		"dialerProxyName": {"香港前置"},
	})
	if resp2.Code != utils.SUCCESS {
		t.Fatalf("second add with different name failed: %+v", resp2)
	}
	if dataMap, ok := resp2.Data.(map[string]any); ok && dataMap["skipped"] == true {
		t.Fatalf("expected second add with different name not to be skipped, got %+v", resp2)
	}

	// 3. 备注名称相同时仍应拒绝
	respSameName := performNodeAddFormRequest(t, url.Values{
		"link": {baseLink},
		"name": {"新加坡-中转"},
	})
	if respSameName.Code != utils.ERROR {
		t.Fatalf("expected duplicate remark name to fail, got %+v", respSameName)
	}

	// 验证库内两份节点共存且各自保留独立名称与前置配置
	var nodes []models.Node
	if err := database.DB.Order("id asc").Find(&nodes).Error; err != nil {
		t.Fatalf("query nodes: %v", err)
	}
	if len(nodes) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(nodes))
	}
	if nodes[0].Name != "新加坡-直连" || nodes[1].Name != "新加坡-中转" {
		t.Fatalf("unexpected node names: %q, %q", nodes[0].Name, nodes[1].Name)
	}
	if nodes[1].DialerProxyName != "香港前置" || nodes[1].EffectiveName() != "新加坡-中转" {
		t.Fatalf("unexpected second node config: DialerProxyName=%q EffectiveName=%q", nodes[1].DialerProxyName, nodes[1].EffectiveName())
	}
	if nodes[0].LinkHash == nodes[1].LinkHash {
		t.Fatalf("expected distinct LinkHash values for stored copies")
	}

	// 4. 开启手动节点内容去重后：即使备注名称不同，相同内容节点也应被跳过
	if err := models.SetSetting("manual_node_content_dedup_enabled", "true"); err != nil {
		t.Fatalf("enable manual dedup setting: %v", err)
	}
	resp3 := performNodeAddFormRequest(t, url.Values{
		"link": {baseLink},
		"name": {"新加坡-三号"},
	})
	if resp3.Code != utils.SUCCESS {
		t.Fatalf("third add returned unexpected error: %+v", resp3)
	}
	dataMap, ok := resp3.Data.(map[string]any)
	if !ok || dataMap["skipped"] != true {
		t.Fatalf("expected skipped=true when manual dedup enabled, got %+v", resp3)
	}
}

func TestNodeDedupConfigEndpoints(t *testing.T) {
	setupNodeUpdateAPITestDB(t)

	// 默认状态：crossAirportDedupEnabled=true, manualNodeContentDedupEnabled=false
	getRec := httptest.NewRecorder()
	getCtx, _ := gin.CreateTestContext(getRec)
	getCtx.Request = httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/settings/node-dedup", nil)
	GetNodeDedupConfig(getCtx)

	var getResp utils.Response
	if err := json.Unmarshal(getRec.Body.Bytes(), &getResp); err != nil {
		t.Fatalf("decode get config: %v", err)
	}
	getData, ok := getResp.Data.(map[string]any)
	if !ok {
		t.Fatalf("unexpected get config payload: %+v", getResp.Data)
	}
	if getData["crossAirportDedupEnabled"] != true || getData["manualNodeContentDedupEnabled"] != false {
		t.Fatalf("unexpected default dedup config: %+v", getData)
	}

	// 仅更新 manualNodeContentDedupEnabled=true，应不影响 crossAirportDedupEnabled
	body := []byte(`{"manualNodeContentDedupEnabled":true}`)
	postRec := httptest.NewRecorder()
	postCtx, _ := gin.CreateTestContext(postRec)
	postCtx.Request = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/settings/node-dedup", bytes.NewReader(body))
	postCtx.Request.Header.Set("Content-Type", "application/json")
	UpdateNodeDedupConfig(postCtx)

	var postResp utils.Response
	if err := json.Unmarshal(postRec.Body.Bytes(), &postResp); err != nil {
		t.Fatalf("decode post config: %v", err)
	}
	if postResp.Code != utils.SUCCESS {
		t.Fatalf("update dedup config failed: %+v", postResp)
	}

	getRec2 := httptest.NewRecorder()
	getCtx2, _ := gin.CreateTestContext(getRec2)
	getCtx2.Request = httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/settings/node-dedup", nil)
	GetNodeDedupConfig(getCtx2)
	var getResp2 utils.Response
	if err := json.Unmarshal(getRec2.Body.Bytes(), &getResp2); err != nil {
		t.Fatalf("decode second get config: %v", err)
	}
	getData2, ok := getResp2.Data.(map[string]any)
	if !ok {
		t.Fatalf("unexpected second get config payload: %+v", getResp2.Data)
	}
	if getData2["crossAirportDedupEnabled"] != true || getData2["manualNodeContentDedupEnabled"] != true {
		t.Fatalf("unexpected updated dedup config: %+v", getData2)
	}
}
