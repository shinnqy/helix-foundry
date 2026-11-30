# 第 7 章：HelixDB 接入与知识图谱落地（代理围栏、查询 AST 与证据图模型）

**上一章留下的问题**：Ontology Agent 在执行 `Ingest`、`Extract`、`Revise`、`Read`、`Ask` 时，都需要频繁读写图数据库 HelixDB。如果直接把 HelixDB 的地址、管理员密钥（Provisioner Key）和租户头交给跑着 LLM 的 Sidecar，会发生四件灾难性的事：
1. **越权与凭证泄漏**：Agent 一旦被恶意文档 Prompt 注入或出现 bug，可能拿走密钥去读写其他租户的图库。
2. **双写脑裂（Split-Brain）**：Worker A 因为网络卡顿丢了租约，Worker B 接管了同一个本体的加载任务；如果 Worker A 旁边的 Agent 还在继续往 HelixDB 发写请求，两个写入者就会把图谱写烂！
3. **只读接口被偷渡写操作**：`Read` / `Ask` / `Revise` 只应该读图，怎么从协议层 100% 物理阻断任何写操作？
4. **多版本互相污染**：单机版只有一个 HelixDB 实例，托管版一个本体也可能同时保留最近好几个 Load 用于随时回滚——怎么做到彻底隔离、互不干扰，还能精确追溯每一条事实的来源证据？

**本章要回答**：Foundry 是如何接入、代理、保护并操作 HelixDB 的？知识图谱里的**实体、关系、事务版本、来源证据（Evidence）与待审项（Review）**在 HelixDB 里到底是怎么建模和查询的？

```text
先看哪一层要改：
pkg/helixgateway/   新建    直连 HelixDB /v2/query 的控制面 HTTP 客户端
graphproxy/         新建    读写代理 Proxy（每次尝试独立令牌 + 租约硬围栏 + 429/503 退避重试）
                            只读代理 ReadProxy（每调用独立令牌 + request_type="read" 校验与重序列化）
GraphWorker         接入    创建临时 Proxy + 租约围栏 (Lease - HelixTimeoutSecs)，传入 HelixTarget
ReadService/Ask/Rev 接入    共享 ReadProxy，单次调用 Register(ctx, binding) 领临时只读令牌
api/reviews*.go     接入    4 处 Go 侧直查 HelixDB 的 /v2/query JSON AST 示例
```

## 本章任务卡

| | |
|---|---|
| **要解决什么** | 安全、隔离、高可靠地把 Foundry 和 Ontology Agent 接入 HelixDB，并落地完整的“业务图谱 + 溯源证据 + 治理审核”数据模型 |
| **要实现什么** | `helixgateway.Client`、`graphproxy.Proxy`（读写代理）、`graphproxy.ReadProxy`（只读代理防走私）、租约硬围栏、HelixDB `/v2/query` JSON AST 构造与图谱数据模型 |
| **要调用什么** | HelixDB `POST /v2/query`、`X-Helix-Require-Writer`、`X-Helix-Await-Durable`、`crypto/subtle.ConstantTimeCompare`、`context.AfterFunc` |
| **为什么这样做** | 绝不信任 Sidecar；用零共享密钥的本地回环代理实现租户锁定、只读强制、租约硬熔断和网关限流自动退避；在图谱内通过 `foundry_load` 戳记实现零成本多版本隔离 |

## 7.1 先理清架构：谁直连 HelixDB？为什么 Go 里没有 HQL 文本？

读本仓库源码时初学者常惊讶地发现：**整个 `backend/` Go 代码里没有任何 HQL（Helix Query Language）编译或文本拼接！**

Foundry 与 HelixDB 的唯一通信协议是 **HTTP `POST /v2/query`**，请求体是 HelixDB v3 的 **结构化 JSON Query AST**（例如 `{"request_type":"read","query":{"read":{"entries":[...],"returns":[...]}}}`）：

```text
                         ┌───────────────────────────────────────────────────────┐
                         │                Foundry Go 控制面                       │
                         │                                                       │
  Ontology Agent ───────►│  ① graphproxy.Proxy (读写，每任务临时 127.0.0.1:0)     │
  (Ingest/Extract/Delete)│     • 临时 32 字节令牌  • 租约围栏  • 429/503 退避     │
                         │                        │                              │
  Ontology Agent ───────►│  ② graphproxy.ReadProxy (只读，单 Pod 共享)            ├──► helixgateway.Client
  (Read/Ask/Revise/Audit)│     • 强制 request_type=="read" + 重序列化防走私       │     POST /v2/query
                         │                        │                              │     (+ ProvisionerKey
  Foundry API/Worker ────┼──③ 4 处直读 (/v2/query AST)：                          │      + X-Helix-Tenant-ID)
  (审核列表/单点核验/引文/ │     ListFoundryReviews / SettleFoundryReview /       │            │
   AskingQuery)          │     foundryFactQuote / AskingQuery                    │            ▼
                         └───────────────────────────────────────────────────────┘     ┌──────────────┐
                                                                                       │   HelixDB    │
                                                                                       └──────────────┘
```

**分工清晰到极致：**
- **所有写入（`Ingest`、`Extract`、`DeleteLoad`）** 和 **所有涉及 Datalog 规则推理/自然语言问答的读取（`Read`、`Ask`、`Revise`、`Audit`、`Compare`）**：由 Rust Ontology Agent 编译成 `/v2/query` JSON AST，经由 Go 的 `graphproxy` 转发给 HelixDB。
- **4 处简单快速的元数据查询**：Go 后端直接构造极简的只读 `/v2/query` AST，经由 `helixgateway.Client` 发给 HelixDB（查审核列表、核验审核目标实体是否存在、查单条证据的引文偏移、查哪些文档正在问某个名字）。

## 7.2 最底层：控制面网关客户端 `helixgateway.Client`

直接参考 `backend/pkg/helixgateway/helixgateway.go`，它负责把经过校验的 JSON 请求发给 HelixDB，并注入仅控制面知道的认证头和租户头：

文件：`pkg/helixgateway/helixgateway.go`

<!-- file: pkg/helixgateway/helixgateway.go -->

```go
package helixgateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

var ErrResponseTooLarge = errors.New("helixgateway: response exceeds limit")

type Response struct {
	StatusCode  int
	ContentType string
	Body        []byte
}

// NewHTTPClient 禁用环境代理与自动重定向，防止敏感头（Authorization）被重定向带走。
func NewHTTPClient(timeout time.Duration) *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	return &http.Client{
		Timeout:   timeout,
		Transport: tr,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

type Client struct {
	HTTP             *http.Client
	ProvisionerKey   string // 托管模式必填；本地单机模式为空且 Keyless=true
	Keyless          bool
	MaxResponseBytes int64  // 默认 32 MiB
}

func (c *Client) Query(ctx context.Context, endpoint, tenantID string, body []byte, extra http.Header) (Response, error) {
	if (c.ProvisionerKey == "" && !c.Keyless) || c.HTTP == nil || c.MaxResponseBytes <= 0 {
		return Response{}, fmt.Errorf("helixgateway: client not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return Response{}, err
	}
	// 先加透传白名单头（如 X-Helix-Require-Writer），再由控制面覆盖关键安全头！
	for name, values := range extra {
		for _, v := range values {
			req.Header.Add(name, v)
		}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Del("Authorization")
	if c.ProvisionerKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.ProvisionerKey)
	}
	if tenantID != "" {
		req.Header.Set("X-Helix-Tenant-ID", tenantID)
	}

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return Response{}, err
	}
	defer resp.Body.Close()

	// LimitReader(+1) 精确识别超限，防止恶意外层响应把内存打爆。
	data, err := io.ReadAll(io.LimitReader(resp.Body, c.MaxResponseBytes+1))
	if err != nil {
		return Response{}, err
	}
	if int64(len(data)) > c.MaxResponseBytes {
		return Response{}, ErrResponseTooLarge
	}
	return Response{StatusCode: resp.StatusCode, ContentType: resp.Header.Get("Content-Type"), Body: data}, nil
}
```

## 7.3 读写代理 `graphproxy.Proxy` 与租约硬围栏

每次 `GraphWorker` 执行一个加载/抽取/删除任务，都会在 `127.0.0.1:0`（系统随机空闲端口）起一个**一次性读写代理**，生成一把 32 字节随机 Bearer Token，把 `{URL, Token, MaxRequestBytes: 2 MiB}` 传给 Ontology Agent。

文件：`graphproxy/proxy.go`

<!-- file: graphproxy/proxy.go -->

```go
package graphproxy

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"time"

	"example.com/my-foundry/pkg/helixgateway"
)

const (
	MaxRequestBytes  = 2 << 20  // 单条查询体上限 2 MiB
	MaxResponseBytes = 32 << 20 // 响应上限 32 MiB
	QueryPath        = "/v2/query"
)

// 写代理只允许透传这两个 Helix 头：要求发往主节点写、要求落盘持久化。
// 任何其他 X-Helix-* 头（尤其是 X-Helix-Tenant-ID！）一律 400 拒绝！
var writePassThrough = []string{"X-Helix-Require-Writer", "X-Helix-Await-Durable"}

type Binding struct {
	OntologyID string
	TenantID   string
	Endpoint   string // 例如 http://127.0.0.1:6969/v2/query
}

type Proxy struct {
	ctx      context.Context
	binding  Binding
	gateway  *helixgateway.Client
	token    string
	listener net.Listener
	server   *http.Server
}

func Serve(ctx context.Context, binding Binding, gateway *helixgateway.Client) (*Proxy, error) {
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &Proxy{
		ctx: ctx, binding: binding, gateway: gateway,
		token:    base64.RawURLEncoding.EncodeToString(secret),
		listener: ln,
	}
	// 关键：BaseContext 绑定到任务 ctx！任务结束或租约硬围栏触发时，所有在途请求瞬间取消！
	p.server = &http.Server{
		Handler:           p,
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	go func() { _ = p.server.Serve(ln) }()
	return p, nil
}

func (p *Proxy) URL() string   { return "http://" + p.listener.Addr().String() }
func (p *Proxy) Token() string { return p.token }
func (p *Proxy) Close() error  { return p.server.Close() }

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if p.ctx.Err() != nil {
		http.Error(w, "attempt ended", http.StatusServiceUnavailable)
		return
	}
	if r.URL.Path != QueryPath || r.Method != http.MethodPost {
		http.Error(w, "only POST /v2/query is served", http.StatusMethodNotAllowed)
		return
	}
	got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	// 常量时间比较，防止计时侧信道攻击。
	if !ok || subtle.ConstantTimeCompare([]byte(got), []byte(p.token)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	body, extra, ok := readQuery(w, r, writePassThrough)
	if !ok {
		return
	}
	// 真实代码还会每 30 秒重新检查绑定（数据库是否暂停/删除），并对 429/503 限流做指数退避重试。
	resp, err := p.gateway.Query(r.Context(), p.binding.Endpoint, p.binding.TenantID, body, extra)
	if err != nil {
		http.Error(w, fmt.Sprintf("gateway error: %v", err), http.StatusBadGateway)
		return
	}
	if resp.ContentType != "" {
		w.Header().Set("Content-Type", resp.ContentType)
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(resp.Body)
}

func readQuery(w http.ResponseWriter, r *http.Request, allowed []string) ([]byte, http.Header, bool) {
	extra := http.Header{}
	for name, values := range r.Header {
		if !strings.HasPrefix(strings.ToLower(name), "x-helix-") {
			continue
		}
		canonical := http.CanonicalHeaderKey(name)
		if !slices.Contains(allowed, canonical) {
			http.Error(w, canonical+" is not accepted", http.StatusBadRequest)
			return nil, nil, false
		}
		extra[canonical] = values
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, MaxRequestBytes+1))
	if err != nil || len(body) > MaxRequestBytes {
		http.Error(w, "body too large or unreadable", http.StatusRequestEntityTooLarge)
		return nil, nil, false
	}
	return body, extra, true
}
```

### 什么是“租约硬围栏（Lease Fencing）”？

再回头看第 2 章的续约 goroutine：普通 Worker 只有在 MySQL 明确返回 `ErrNotFound` 时才会取消任务。但如果是 **MySQL 短暂断网 60 秒**，续约 SQL 一直超时失败，此时租约已经到期，另一台机器上的 Worker B 已经接管了这个本体的加载任务！

为了彻底杜绝双写，`backend/workers/foundry-graph-worker/task.go:357` 做了一道极其硬核的**时间围栏**：
- 每次成功续约时，重置一个本地定时器 `fence := time.NewTimer(Lease - HelixTimeoutSecs)`；
- 一旦在 `Lease - HelixTimeoutSecs` 之内没能成功续约（不管是因为 MySQL 断了还是租约丢了），**本地定时器直接引爆 `cancel()`**——`graphproxy.Proxy` 的 `BaseContext` 立刻取消，切断所有往 HelixDB 的在途写请求，再留足 `HelixTimeoutSecs` 的余量确保旧写请求彻底死透之后，新 Worker 才会开始写！

## 7.4 只读代理 `graphproxy.ReadProxy`：为什么要“反序列化再重新序列化”？

`foundry-read`、`AskWorker`、`Revise`、`HealWorker` 只需要读图，绝不能写图。本项目 `backend/graphproxy/readonly.go` 的只读拦截有两行神来之笔（第 137–153 行），初学者一定要看懂为什么：

文件：`graphproxy/readonly.go`

<!-- file: graphproxy/readonly.go -->

```go
package graphproxy

import (
	"encoding/json"
	"net/http"
)

// readPassThrough 只放行 X-Helix-Require-Writer（确保读到刚提交的写），拒绝 X-Helix-Await-Durable。
var readPassThrough = []string{"X-Helix-Require-Writer"}

// sanitizeReadOnlyBody 从协议层 100% 保证只能转发只读查询！
func sanitizeReadOnlyBody(body []byte) ([]byte, error) {
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(body, &envelope); err != nil {
		return nil, err
	}
	// 1. 拒绝驼峰别名 "requestType"，防止网关与代理识别不同字段。
	if _, alias := envelope["requestType"]; alias {
		return nil, http.ErrNotSupported
	}
	var requestType string
	if err := json.Unmarshal(envelope["request_type"], &requestType); err != nil || requestType != "read" {
		return nil, http.ErrNotSupported
	}
	// 2. 关键防线：用解析后的 map 重新 Marshal！
	//    原因：如果恶意请求构造重复键 {"request_type":"write","request_type":"read"}，
	//    Go 的 json.Unmarshal 会取最后一个键（"read" 放行！），但下游 Rust/serde 或其他解析器
	//    可能取第一个键（"write" 执行写操作！）。重序列化后 map 里只剩唯一一个 "request_type":"read"！
	return json.Marshal(envelope)
}
```

这就是为什么读懂源码每一行能让你功力大增——没有安全工程经验的人根本想不到 **JSON 重复键走私（Duplicate-Key Smuggling）**，而这里三行 `Unmarshal → Check → Marshal` 把洞彻底焊死！

---

## 7.5 知识图谱在 HelixDB 里到底长什么样？

现在来看最核心的问题：**业务实体、关系、版本隔离、事务历史、来源证据和待审项，到底是怎么落进 HelixDB 的节点和边里的？**

HelixDB 是一个带属性和索引的图数据库，Foundry 在里面划出清晰的两层命名空间（见 `src/shared/foundry-labels.ts` 与 `backend/api/reviews.go`、`review_labels.go`、`ontologyagent/asking.go`）：

### 1. 业务实体节点与关系边（按 `ontology.toml` 命名）

- **业务实体节点**：`$label = <TypeName>`（如 `Account`、`Contact`、`Commitment`）
  - **隔离与溯源戳记（Stamps）**：
    - `foundry_load`：所属 Load 的 ULID（**全局每一条点、每一条边都带！** 多版本、多 Load 共享一个 HelixDB 实例靠它完全隔离）
    - `foundry_tx`：写入该节点的事务 ID
  - **身份锚点**：
    - Keyed 类型：`entity_key`（如 `"sACC-007"` 或 `"sACC-007|d2026-10-01"`）
    - Named 类型：`norm_name`（如 `"5000 service credit"`）
  - **业务属性与名称索引**：
    - 声明的所有 `props`（如 `account_name = "Northwind Traders"`、`notice_days = 60`）
    - 隐藏索引属性 `<prop>__nn`（如 `account_name__nn = "northwind traders"`，专供文档消歧与前端不区分大小写搜索，前端属性面板自动隐藏）

- **业务关系边**：`$label = <link_name>`（如 `contact_at`、`promised_to`）
  - 带有 `foundry_load`、`foundry_tx`、`fact_key`（该条事实的唯一规范键）、`confidence`（文档抽取置信度）、以及边上声明的属性。

### 2. Foundry 系统与溯源证据子图（所有标签以 `Foundry` / `FOUNDRY_` 开头）

为了让每一条知识都能**一键点回数据库源表行或文档原文高亮区间**，知识图谱里同时存着一套完整的元数据与证据子图：

```text
  [FoundryLoad]  (Load 标记节点：记录 foundry_load、ontology_version="foundry-v1"、流位置；最先写、最后删)
  [FoundryTx]    (事务节点：记录来源 SyncID/ChangeSeq 或 DocumentID/UploadedAt、有效时间 valid_time)

  业务子图：
  (Commitment "5000 credit") ──[promised_to, fact_key="fk_99"]──► (Account "Northwind", entity_key="sACC-007")
                                                                         ▲
  证据子图（Provenance）：                                                 │ FOUNDRY_CONCERNS
  (FoundryEvidence)                                                (FoundryReview)
   • foundry_load = <loadID>                                        • review_key, reason="ambiguous"|"prop_conflict"|...
   • fact_key = "fk_99" (或 entity+prop)                            • doc_id, section, start, end, quote
   • kind = "row" → source, mapping, row_key                        • norm_name / candidates / values / claim_key
   • kind = "quote" → doc_id, start, end, quote, confidence         • statement / confidence / ends
        │
        │ FOUNDRY_FROM_SECTION
        ▼
  (FoundrySection) ──[FOUNDRY_IN_DOCUMENT]──► (FoundryDocument)
   • ordinal = 0, text...                      • doc_id, uri

  (FoundryMention) ──[FOUNDRY_MENTION_OF]──► (Account / Contact / ...)
   • section, start, end (用于在文档原文里高亮实体提及)

  (FoundryViolation)
   • 存储 Datalog [constraints.*] 与 cardinality/required 扫描出的违规记录
```

**为什么这套“图内证据建模”比把证据塞进 MySQL 强十倍？**
1. **原子级版本一致性**：删除一个过期 Load（`DeleteLoad`）或把线上切回旧 Load 时，点、边、证据、审核项和违规记录全部按同一个 `foundry_load` 一起切换或一起清理，永远不会出现“图里数据是 v2、MySQL 证据还指向 v1”的撕裂！
2. **一跳直达**：无论是图探索器点开一条边查“谁说的”（`evidence`）、文档阅读器打开一份合同把所有提及和引文一次性高亮出来，还是业务问答 `Ask` 生成可点击的 `[c1]` 引用，全部都在同一套图结构里完成！

## 7.6 Go 侧直查 HelixDB 的 `/v2/query` JSON AST 实战

为了让你真正摸到 HelixDB 的查询语句，下面直接看本项目 `backend/ontologyagent/asking.go` 里 Go 直查 HelixDB 的真实 JSON AST（用来找出某 Load 里所有正在询问某个名字的 `FoundryReview` 节点）：

文件：`ontologyagent/asking.go`

<!-- file: ontologyagent/asking.go -->

```go
package ontologyagent

import "encoding/json"

// AskingQuery 构造 HelixDB v3 只读 AST：
// 等价逻辑：MATCH (r:FoundryReview)
//          WHERE r.foundry_load == $load AND r.type == $type AND r.norm_name == $name
//          LIMIT 100000
//          RETURN r.doc_id, r.reason
func AskingQuery(loadID, entityType, normName string) ([]byte, error) {
	req := map[string]any{
		"request_type": "read",
		"query": map[string]any{
			"read": map[string]any{
				"entries": []any{
					map[string]any{
						"name": "reviews",
						"op": map[string]any{
							"limit": map[string]any{
								"count": 100000, // 必须是字面量！HelixDB 只有字面量 limit 才能触发提前终止
								"input": map[string]any{
									"nodes_where": map[string]any{
										"predicate": map[string]any{
											"and": []any{
												eqPred("$label", "FoundryReview"),
												eqPred("foundry_load", loadID),
												eqPred("type", entityType),
												eqPred("norm_name", normName),
											},
										},
									},
								},
							},
						},
					},
				},
				"returns": []any{
					map[string]any{
						"name":   "reviews",
						"source": "reviews",
						"shape": map[string]any{
							"values": []string{"doc_id", "reason"}, // 只投影需要的 2 列，跳过大文本 quote！
						},
					},
				},
			},
		},
	}
	return json.Marshal(req)
}

func eqPred(field, val string) map[string]any {
	return map[string]any{
		"eq": map[string]any{"field": field, "value": val},
	}
}
```

**逐行看 HelixDB 查询的两个黄金法则（全项目第 7、9 章通用）：**
1. **永远把 `$label == "..."` 与 `foundry_load == "..."` 放进 `nodes_where` 的 `and` 里**：HelixDB 会直接对两个等值位图（Bitmap）求交集，毫秒级定位，绝不扫描全库节点！
2. **`limit` 和 `range` 的边界必须写字面量，且用 `shape.values` 只投影需要的字段**：把大字段（如整段文档 `quote` 或向量）挡在反序列化之外，响应体积和延迟瞬间下降一个数量级。

## 7.7 Load 的生命周期、切换回滚与分批回收（`DeleteLoad`）

一个本体在迭代中会不断产生新的 Load（例如 v1 的 Load A、数据刷新后的 Load B、v2 的 Load C）：
- **切换与回滚（`SetCurrentFoundryLoad`）**：只改 MySQL 里 `ontologies.current_load_id` 指针，毫秒级生效；如果目标 Load 比最新的文档或审核决策旧，后台自动补发一条 `extract` / `resend` 任务追齐。
- **保留与清理（`RetainLoads` + `DeleteLoad`）**：只保留最近 `RetainLoads` 个 Load，更老的标记为 `deleting`，由 `GraphWorker` 调 `Agent.DeleteLoad` 按每批最多 `5000` 条的节奏，**先删边 → 再删点 → 最后删 `FoundryLoad` 标记节点**（全程幂等、崩溃可续传），绝不会因为一次性大事务把 HelixDB 内存打爆！

### 走一遍：写入一条边后，HelixDB 里多了什么？

当 Acme Corp 的 `call-northwind-q3.md` 成功抽出 `Commitment —[promised_to]→ Account(sACC-007)`：
1. `GraphWorker` 拿本尝试的临时 `Proxy`（`127.0.0.1:54321`，令牌 `t_abc...`，租约硬围栏 `20s`）发给 Agent。
2. Agent 向 `http://127.0.0.1:54321/v2/query` 发送带 `X-Helix-Require-Writer: true` 和 `X-Helix-Await-Durable: true` 的写请求。
3. `Proxy` 校验路径、令牌、头白名单与绑定状态，经 `helixgateway.Client` 转发到 `http://127.0.0.1:6969/v2/query`。
4. HelixDB 落盘：
   - 1 个 `Commitment` 节点（`foundry_load="01J..."`, `norm_name="5000 service credit"`）
   - 1 条 `promised_to` 边（`foundry_load="01J..."`, `fact_key="fk_99"`, `confidence=0.92`）
   - 1 个 `FoundryEvidence` 节点（`fact_key="fk_99"`, `doc_id="doc_1"`, `start=61`, `end=112`, `quote="我们承诺在 2026-11-30 前给 Northwind 提供 5000 美元服务抵扣"`）并用 `FOUNDRY_FROM_SECTION` 连向 `FoundrySection(ordinal=0)`！

### 检查点

1. 给 `ReadProxy` 写一个安全单元测试：构造 `{"request_type":"write","request_type":"read","query":{}}`，验证经过 `sanitizeReadOnlyBody` 重序列化后，转发给模拟网关的 JSON 字符串里**只包含一个 `"request_type":"read"`**，绝不残留 `"write"`！
2. 构造一个携带非法头 `X-Helix-Tenant-ID: other-tenant` 的请求发给 `graphproxy.Proxy`，验证代理直接返回 `400 Bad Request`。
3. 向本地运行的 HelixDB（`127.0.0.1:6969/v2/query`）发送 `AskingQuery`，确认 `200 OK` 返回合法结构。

**新的症状出现了**：现在多源结构化表和非结构化文档都已经进了 HelixDB，且每一条事实都有据可查。但只要开始抽真实业务文档，立刻会冒出四个现实治理难题：
1. 文档里说“Northwind”到底指 `Northwind US` 还是 `Northwind EU`？（歧义）
2. 合同 A 说解约通知期 60 天，合同 B 说 30 天，听谁的？（属性冲突）
3. LLM 抽出了很多文档反复提到的新关系“归属于某大区”，但本体里根本没定义这条边！（本体落后于现实）
4. 公司里实习生只应该看到“支持工单”，不能看“财务账单”和“合同条款”，怎么不建两套图谱就做到细粒度隔离？

第 8 章，我们进入**数据治理闭环**！
