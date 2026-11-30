# 第 3 章：多源数据接入、连接器与增量同步

**上一章留下的问题**：`SyncWorker` 只是打印了一行 `[STUB]` 日志，没有真正连上 PostgreSQL、MySQL、SaaS API 或 S3，也没有保存同步下来的数据快照，更做不到增量同步与安全防护。

**本章要回答**：如何设计一套统一的连接器抽象，安全地保存用户凭证、抵御 SSRF 攻击，并把多源数据可靠地同步为“不可变快照 + 变更批次（Delta）”？

```text
先看哪一层要改：
cmd/foundry        小改       注入 SecretBox Keyring、S3 客户端与 Connector Catalog
store              扩展       增加 connector_tables、connector_change_batches、connector_replaced_snapshots
SyncWorker         替换内部    不再打日志，调用 syncer.Run(ctx, sync)             ← 从这里往里走
  ├─ secretbox     新建       AES-256-GCM 凭证密封（带上下文 AAD）
  ├─ connector     新建       Kind / ChangeReader / SnapshotKind / Targeted + Guard SSRF 防护 + PG/CDC/SaaS/S3/Events
  ├─ snapshot      新建       流式写 .jsonl.gz、顺序无关 Digest、Compare 差分、ChangeSet Merge
  └─ syncer        新建       全量/增量自动决策、定期对账、租约保护发布
```

## 本章任务卡

| | |
|---|---|
| **要解决什么** | 接入 15 种异构数据源（关系库、SaaS、对象存储、推送事件），同时保证凭证安全、内网防穿透、全量一致性与增量高效同步 |
| **要实现什么** | `secretbox.Keyring`、`connector` 接口族与 `Guard`、PostgreSQL 统一快照与 `pgoutput` CDC、`snapshot.Writer`/`Compare`/`Merge`、`syncer.Run` 编排器 |
| **要调用什么** | `crypto/aes` + `cipher.NewGCM`、`net.Resolver`、`pgx/v5` + `pglogrepl`、`compress/gzip`、`crypto/sha256`、`aws-sdk-go-v2/service/s3` |
| **为什么这样做** | 用“最小必需接口 + 可选能力接口”适配不同数据源；把数据落成“不可变 S3 快照 + 顺序化 Delta 批次”，下游 Ontology 建模和图谱加载就能彻底与外部源解耦，重试永远读到同一份输入 |

## 3.1 安全底座：为什么凭证不能裸存，且必须绑定行 ID？

连外部数据库和 SaaS 必须存密码或 API Key。初学者常直接用 AES 加密存进 `connectors` 表，但这还不够安全：如果攻击者（或代码 bug）把 A 租户连接器的密文复制到 B 租户的行里，或者改了 `secret_key_id` 列，普通加密就能被跨行解开！

本项目 `backend/pkg/secretbox/secretbox.go` 用**轮换式 AES-256-GCM + 绑定上下文的 AAD（附加认证数据）**根治这个问题。

文件：`pkg/secretbox/secretbox.go`

<!-- file: pkg/secretbox/secretbox.go -->

```go
package secretbox

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
)

const (
	keyBytes   = 32
	nonceBytes = 12
)

// ErrOpen 故意不区分“密钥错 / 上下文错 / 密文被篡改”，避免泄露预言机信息。
var ErrOpen = errors.New("secretbox: cannot open sealed value")

type Keyring struct {
	current string
	aeads   map[string]cipher.AEAD
}

func NewKeyring(current string, keys map[string][]byte) (*Keyring, error) {
	if _, ok := keys[current]; !ok {
		return nil, fmt.Errorf("secretbox: current key %q missing", current)
	}
	aeads := make(map[string]cipher.AEAD, len(keys))
	for id, key := range keys {
		if len(key) != keyBytes {
			return nil, fmt.Errorf("secretbox: key %q must be 32 bytes", id)
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return nil, err
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return nil, err
		}
		aeads[id] = aead
	}
	return &Keyring{current: current, aeads: aeads}, nil
}

// Seal 用当前主密钥加密，context 绑定存储位置（如 "connector:<id>"）。
func (k *Keyring) Seal(plaintext []byte, context string) (sealed []byte, keyID string, err error) {
	nonce := make([]byte, nonceBytes)
	if _, err := rand.Read(nonce); err != nil {
		return nil, "", err
	}
	aead := k.aeads[k.current]
	// 把 nonce 拼在密文前面一起存，AAD 同时绑定 keyID 与 context。
	return aead.Seal(nonce, nonce, plaintext, associatedData(k.current, context)), k.current, nil
}

func (k *Keyring) Open(sealed []byte, keyID, context string) ([]byte, error) {
	aead, ok := k.aeads[keyID]
	if !ok || len(sealed) < nonceBytes+aead.Overhead() {
		return nil, ErrOpen
	}
	plaintext, err := aead.Open(nil, sealed[:nonceBytes], sealed[nonceBytes:], associatedData(keyID, context))
	if err != nil {
		return nil, ErrOpen
	}
	return plaintext, nil
}

func associatedData(keyID, context string) []byte {
	return []byte("helix.secretbox\x00v1\x00" + keyID + "\x00" + context)
}
```

**逐行看 `secretbox.go`：**
- **`associatedData` 同时拼入 `keyID` 和 `context`（`"connector:" + connectorID`）**：GCM 在校验认证标签（Tag）时会把 AAD 算进去。把密文挪到另一条连接器记录，哪怕密钥一模一样，`Open` 也会返回 `ErrOpen`。
- **`Keyring` 支持多把密钥**：未来需要密钥轮换时，只需往 `keys` map 里加一把新密钥并把 `current` 指向它；新写入自动用新密钥，老记录仍能用 `secret_key_id` 对应的旧密钥解开。

## 3.2 第二道安全防线：SSRF 防护与 `Targeted` 防凭证外泄

如果用户输入 PostgreSQL 地址 `169.254.169.254`（云元数据地址）或内网 MySQL 地址 `127.0.0.1:3306`，或者先填好真实库密码，再把 `host` 改成攻击者服务器来“复用旧密码”，就会出严重安全事故。

本项目在 `backend/connector/guard.go` 和 `connector.go` 做了两重防御：
1. **`Guard`（防 DNS Rebinding）**：在真正 `Dial` 前自己解析 DNS，只要返回的**任意一个 IP** 落入回环、私有网段、链路本地、CGNAT（`100.64.0.0/10`）、Teredo/NAT64 嵌套私有地址，直接拒绝；否则**直接拨号到已检验的 IP**，避免“校验时返回公网 IP、拨号时 DNS 变内网 IP”的重绑定攻击。HTTP 客户端同时禁用代理与重定向（`CheckRedirect` 返回 `http.ErrUseLastResponse`）。
2. **`Targeted` 接口**：对于允许自定义主机地址的连接器（Postgres、MySQL、PostHog），更新配置时比较新旧 `Target(settings)`——只要目标主机、端口、TLS 模式或 CA 变了，就**绝对不复用**数据库里存的旧凭证，必须让用户重新输入密码！

## 3.3 连接器核心抽象：最小接口 + 可选能力组合

如果把 15 种数据源（PostgreSQL、MySQL、Stripe、GitHub、Linear、Slack、Notion、Google Drive、S3、API 事件源……）全塞进一个巨型接口，每个连接器都要写一堆空方法。

本项目 `backend/connector/connector.go` 和 `changes.go`、`documents.go` 采用 **Go 风格的能力接口组合**：

文件：`connector/connector.go`

<!-- file: connector/connector.go -->

```go
package connector

import (
	"context"
	"encoding/json"
)

type Capture string

const (
	CaptureFull   Capture = "full"   // 每次全量拉取
	CaptureCursor Capture = "cursor" // 按游标列（如 updated_at）增量拉取
	CaptureEvents Capture = "events" // 推送型 API 事件流
	CaptureLog    Capture = "log"    // 数据库日志 CDC（PG pgoutput / MySQL binlog）
)

// Source 是一次操作所需的明文配置与解密后的凭证（绝不把 Secret 存进 Settings JSON）。
type Source struct {
	Settings    json.RawMessage
	Secret      string
	WorkspaceID string
	ConnectorID string
	ForSync     bool      // true 表示正在真正同步，Discover 跳过仅用于前端预览的采样
	Captures    []Capture // 允许使用的捕获方式，连接器从中选最优
}

type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type ForeignKey struct {
	Columns    []string `json:"columns"`
	RefTable   string   `json:"ref_table"`
	RefColumns []string `json:"ref_columns"`
}

type Table struct {
	Name        string       `json:"name"`
	Columns     []Column     `json:"columns,omitempty"`
	PrimaryKey  []string     `json:"primary_key,omitempty"`
	ForeignKeys []ForeignKey `json:"foreign_keys,omitempty"`
	Windowed    bool         `json:"windowed,omitempty"` // 窗口表：未出现不代表被删
	Dense       bool         `json:"dense,omitempty"`    // 事件源表：新字段补 null
}

type Discovery struct {
	Tables      []Table
	Unavailable []string // 凭证权限不足无法读取的表
}

type RowWriter interface {
	Write(row map[string]any) error
	WriteJSON(row []byte) error
}

// Kind 是每种数据源必须实现的最小接口。
type Kind interface {
	Name() string
	DisplayName() string
	Prepare(src Source) (json.RawMessage, error) // 不碰网络，纯校验并补全默认值
	Discover(ctx context.Context, src Source) (Discovery, error)
	Hint(secret string) string // 脱敏提示，如 "sk_live_...9a2f"
	Sync(ctx context.Context, src Source, table Table, w RowWriter) (Table, error)
}

// ---------- 可选能力接口（按需实现，由 syncer 类型断言发现） ----------

// Targeted 防止改 host 偷凭证。
type Targeted interface {
	Target(settings json.RawMessage) (string, error)
}

// SnapshotKind 允许全量读取多张表时共享同一时刻的数据库快照，保证跨表外键一致。
type SnapshotKind interface {
	Kind
	SourceSnapshot(ctx context.Context, src Source) (SourceSnapshot, error)
}

type SourceSnapshot struct {
	Source Source
	Close  func()
}

// ChangeWriter 接收增量变更：Upsert、Delete，或在无法增量时请求整表 Reset。
type ChangeWriter interface {
	UpsertJSON(table string, row []byte) error
	Delete(table string, key map[string]any) error
	Reset(table, reason string) error
}

// ChangeReader 支持增量捕获（CDC、游标或 S3 追加检测）。
type ChangeReader interface {
	Kind
	Capture(src Source, table string) Capture
	Start(ctx context.Context, src Source, tables []Table) (Start, error)
	Changes(ctx context.Context, src Source, tables []Table, cursor json.RawMessage, w ChangeWriter) (json.RawMessage, error)
}

type Start struct {
	Cursor json.RawMessage
	Source *Source // 例如 PG 逻辑复制槽导出的快照连接
	Close  func()
}

// Releaser 在连接器被删除或暂停时释放外部资源（如 PG 逻辑复制槽，防止撑爆客户 WAL 磁盘！）。
type Releaser interface {
	Release(ctx context.Context, src Source, cursor json.RawMessage) error
}

// DocumentKind / PassKind 用于同时产出结构化行与非结构化文档的 SaaS（Slack、Notion、Google、Granola）。
type DocumentKind interface {
	Kind
	Streams(src Source) []string
}
```

**逐行看这套接口设计为什么高明：**
- **`Prepare` 不碰网络，只做规范化**：创建连接器前就能瞬间校验参数合法性并写入默认值。
- **`Start` 在全量读取之前调用，并返回可选的 `Start.Source`**：这是数据库全量 + CDC 无缝衔接的精髓！看下面 PostgreSQL 的实现就懂了。
- **`Releaser` 接口**：如果你给客户 PostgreSQL 建了逻辑复制槽 `helix_foundry_<id>`，后来客户在 Foundry 里删了这个连接器却没删槽位，PostgreSQL 会永远保留 WAL 日志直到把客户生产盘打满！所以 `foundry-sync-worker` 专门有一个 `release` 定时循环（`ListStrandedConnectorCursors`）调用 `Releaser.Release` 清理孤儿槽位。

## 3.4 深入一个真实连接器：PostgreSQL 一致性快照与 CDC

本项目 `backend/connector/postgres.go` 与 `postgres_cdc.go` 藏着四个教科书级的数据库工程细节，初学者照写能避开无数坑：

1. **为什么查 `pg_catalog.pg_constraint` 而不是 `information_schema`？**
   在 PostgreSQL 里，如果客户给 Foundry 建的是只读账号（比如 Acme 的 `acme_reader`），`information_schema.table_constraints` 和 `key_column_usage` 会对非表 owner **悄悄隐藏主键和外键**！直接查系统目录 `pg_catalog.pg_constraint` 才能可靠拿到主键和外键。
2. **为什么全量同步用 `SELECT row_to_json(t)::text`？**
   直接让 PostgreSQL 在服务端把每一行序列化成 JSON 字符串，Go 这边直接调 `w.WriteJSON(raw)` 写进 gzip 流，完全跳过 `interface{}` 反射和 Go 侧 JSON 编码开销，而且保留了日期、数值、JSONB 的精确表达。
3. **跨表一致性快照（`SourceSnapshot`）**：
   同时读 `accounts` 和 `subscriptions` 两张表，如果读完 `accounts` 之后来了个新客户并插了一条 `subscription`，就会出现“悬空外键”。所以全量同步开启一个 `REPEATABLE READ, READ ONLY` 事务（并执行 `SET LOCAL idle_in_transaction_session_timeout = 0` 防止长表同步被服务端杀掉），所有表都在这一条连接、同一个事务快照里读完！
4. **全量与 CDC 无缝衔接（`EXPORT_SNAPSHOT` + 按主键回查防 TOAST 缺失）**：
   - `Start()` 用 `pglogrepl` 创建逻辑复制槽 `helix_foundry_<id>` 时指定 `SnapshotAction: "EXPORT_SNAPSHOT"`，拿到一个 `SnapshotName` 和初始 LSN。
   - 随后的初始全量读取执行 `SET TRANSACTION SNAPSHOT '<SnapshotName>'`，保证全量读完的瞬间，逻辑槽里紧跟着的 WAL 既不丢一条也不漏状态。
   - `Changes()` 消费 WAL 时，PostgreSQL 对大字段（TOAST）未修改的列在 WAL 里只发占位符不发值！因此本项目**不直接拼 WAL 里的列值**，而是收集 WAL 里发生变化的**主键值**，然后在同一个只读快照里按主键批量 `SELECT row_to_json(t)` 回查最新完整行（查不到的主键就是 `Delete`）！同时保存列签名 `relationSignatures`（`attname atttypid`），一旦检测到客户执行了 DDL 改表结构，立刻触发 `w.Reset(table, "schema_changed")` 回退全量同步。

其他几类代表性连接器的设计也共享同一套原则：
- **MySQL (`mysql_cdc.go`)**：支持 `gtid_mode=ON` 的 binlog 增量（主从切换不断链），同样收集变更主键后分批回查（每批 500 个 key，上限 5000 个 pending key）。
- **SaaS HTTP 连接器（Stripe / GitHub / Linear / Slack / Notion 等）**：统一用 `fetchWithHeader` 处理 `429`/`5xx`/GitHub `403+Retry-After` 退避重试，时间戳游标自动回拨 `ChangeOverlap = 2m` 防止时钟偏差漏数据。
- **Amazon S3 (`s3_changes.go`)**：记录上次每个文件的 8 字节哈希 `(key, ETag, size)` 和 `Last` 键；若新文件严格追加在 `Last` 之后且表有 `id` 主键，仅做增量 `Append`；一旦发生覆盖、删除或列类型拓宽，自动 `Reset` 整表重读。
- **API 事件源 (`events.go`)**：外部系统把 gzipped NDJSON 推到 `/v1/sources/{source}/pieces`，写进 `foundry_event_batches`（在连接器行锁下严格递增 `seq`），由 `Syncer` 按 `Dense=true` 合并进快照。

## 3.5 不可变快照与差分合并引擎（`snapshot`）

同步下来的行往哪存？如果直接倒进 MySQL，几十万行 JSON 会把控制面数据库撑爆。本项目把每一张表每次同步的结果写成**不可变的 S3 文件**，命名见 `backend/snapshot/snapshot.go`：

```text
全量快照：ws/<ws>/connectors/<conn>/<table_escaped>/<objectID>.jsonl.gz
变更批次：ws/<ws>/connectors/<conn>/<table_escaped>/changes/<batchID>.jsonl.gz
```

同时，MySQL 里新增三张元数据表：
- `connector_tables`：记录每张表当前的 `s3_key`、`columns`/`primary_key`/`foreign_keys` JSON、`row_count`、`content_digest`（32 字节顺序无关 SHA-256）、`change_seq`、`reconciled_at`。
- `connector_change_batches`：记录每次同步产出的增量批次（`seq`、`kind = changes|replace|drop`、`s3_key`、`inserts`/`updates`/`deletes`），下游图谱加载器可以拿它做 **Diff Reload**（第 6 章）！
- `connector_replaced_snapshots`：被替换掉的老 `s3_key` 不会立刻从 S3 删除，先记进这张墓碑表——只有过了宽限期 **且不再被任何活跃的 `foundry_load_jobs.sources` 钉住** 时，才由后台 `sweep` 清理，保证正在加载图谱的任务永远不会遇到 S3 `404`！

下面写出核心的 `snapshot/snapshot.go`（对应 `backend/snapshot/{snapshot,changes}.go`）：

文件：`snapshot/snapshot.go`

<!-- file: snapshot/snapshot.go -->

```go
package snapshot

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
)

var (
	ErrRowLimit  = errors.New("snapshot: row limit exceeded")
	ErrByteLimit = errors.New("snapshot: uncompressed byte limit exceeded")
)

// Pair 唯一标识一行：Key 是规范化主键的 16 字节哈希，Row 是整行规范字节的 8 字节哈希。
type Pair struct {
	Key [16]byte
	Row [8]byte
}

// Writer 把同步行流式写入临时 .jsonl.gz 文件，严格限制行数与解压后字节数。
type Writer struct {
	file     *os.File
	gz       *gzip.Writer
	rows     int64
	bytes    int64
	maxRows  int64
	maxBytes int64
	pairs    []Pair
	pk       []string
}

func NewWriter(pk []string, maxRows, maxBytes int64) (*Writer, error) {
	f, err := os.CreateTemp("", "foundry-snapshot-*.jsonl.gz")
	if err != nil {
		return nil, err
	}
	return &Writer{
		file: f, gz: gzip.NewWriter(f),
		pk: pk, maxRows: maxRows, maxBytes: maxBytes,
	}, nil
}

func (w *Writer) WriteJSON(raw []byte) error {
	line := bytes.TrimSpace(raw)
	if w.rows+1 > w.maxRows {
		return ErrRowLimit
	}
	if w.bytes+int64(len(line))+1 > w.maxBytes {
		return ErrByteLimit
	}
	if _, err := w.gz.Write(line); err != nil {
		return err
	}
	if _, err := w.gz.Write([]byte{'\n'}); err != nil {
		return err
	}
	w.rows++
	w.bytes += int64(len(line)) + 1

	p, err := HashLine(line, w.pk)
	if err != nil {
		return err
	}
	w.pairs = append(w.pairs, p)
	return nil
}

func (w *Writer) Write(row map[string]any) error {
	b, err := json.Marshal(row)
	if err != nil {
		return err
	}
	return w.WriteJSON(b)
}

func (w *Writer) CloseWrite() (digest [32]byte, rows int64, err error) {
	if err := w.gz.Close(); err != nil {
		return digest, 0, err
	}
	return Digest(w.pairs, len(w.pk) > 0), w.rows, nil
}

func (w *Writer) Cleanup() {
	_ = w.file.Close()
	_ = os.Remove(w.file.Name())
}

// HashLine 计算单行的 (KeyHash, RowHash)。
func HashLine(line []byte, pk []string) (Pair, error) {
	var p Pair
	rh := sha256.Sum256(line)
	copy(p.Row[:], rh[:8])
	if len(pk) == 0 {
		copy(p.Key[:], rh[:16])
		return p, nil
	}
	var obj map[string]any
	if err := json.Unmarshal(line, &obj); err != nil {
		return p, err
	}
	vals := make([]any, len(pk))
	for i, col := range pk {
		vals[i] = obj[col]
	}
	kb, err := json.Marshal(vals)
	if err != nil {
		return p, err
	}
	kh := sha256.Sum256(kb)
	copy(p.Key[:], kh[:16])
	return p, nil
}

// Digest 计算顺序无关的内容摘要：哪怕数据库两次全表扫描返回的行顺序不同，摘要完全一致！
func Digest(pairs []Pair, keyed bool) [32]byte {
	sorted := slices.Clone(pairs)
	slices.SortStableFunc(sorted, func(a, b Pair) int {
		if c := bytes.Compare(a.Key[:], b.Key[:]); c != 0 {
			return c
		}
		if !keyed {
			return bytes.Compare(a.Row[:], b.Row[:])
		}
		return 0
	})
	h := sha256.New()
	var buf [8]byte
	for i := 0; i < len(sorted); i++ {
		// 主键相同时保留最后出现的一行（last-writer-wins），跳过前面的重复键。
		if keyed && i+1 < len(sorted) && sorted[i].Key == sorted[i+1].Key {
			continue
		}
		h.Write(sorted[i].Key[:])
		h.Write(sorted[i].Row[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(i))
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// Compare 对比新旧快照，生成 Delta 批次：{"op":"upsert",...} 与 {"op":"delete",...}。
func Compare(prevPath, nextPath string, pk []string, windowed bool, out io.Writer) (ins, upd, del int64, err error) {
	prevHashes, err := indexSnapshot(prevPath, pk)
	if err != nil {
		return 0, 0, 0, err
	}
	seen := make(map[[16]byte]bool, len(prevHashes))
	if err := scanJSONLGz(nextPath, func(line []byte) error {
		p, err := HashLine(line, pk)
		if err != nil {
			return err
		}
		seen[p.Key] = true
		oldRow, existed := prevHashes[p.Key]
		if existed && oldRow == p.Row {
			return nil // 字节级未变，跳过
		}
		if existed {
			upd++
		} else {
			ins++
		}
		_, err = fmt.Fprintf(out, `{"op":"upsert","row":%s}`+"\n", line)
		return err
	}); err != nil {
		return 0, 0, 0, err
	}
	if !windowed {
		// 扫描旧快照找出被删掉的键。
		if err := scanJSONLGz(prevPath, func(line []byte) error {
			p, err := HashLine(line, pk)
			if err != nil {
				return err
			}
			if !seen[p.Key] {
				del++
				_, err = fmt.Fprintf(out, `{"op":"delete","row":%s}`+"\n", line)
				return err
			}
			return nil
		}); err != nil {
			return 0, 0, 0, err
		}
	}
	return ins, upd, del, nil
}

func indexSnapshot(path string, pk []string) (map[[16]byte][8]byte, error) {
	m := map[[16]byte][8]byte{}
	err := scanJSONLGz(path, func(line []byte) error {
		p, err := HashLine(line, pk)
		if err != nil {
			return err
		}
		m[p.Key] = p.Row
		return nil
	})
	return m, err
}

func scanJSONLGz(path string, fn func([]byte) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer gz.Close()
	sc := bufio.NewScanner(gz)
	sc.Buffer(make([]byte, 64*1024), 16<<20)
	for sc.Scan() {
		if b := bytes.TrimSpace(sc.Bytes()); len(b) > 0 {
			if err := fn(b); err != nil {
				return err
			}
		}
	}
	return sc.Err()
}
```

**逐行看 `snapshot.go`：**
- **为什么 `Digest` 要先按 `Key` 排序？** PostgreSQL 的 `SELECT *` 在两次扫描之间行顺序可能因为 VACUUM 或并行扫描而变化。如果直接对文件做 SHA-256，内容明明没变也会误判成“有变更”，白白上传 S3 并触发整个知识图谱重刷！排序后的 `Digest` 做到真正的**顺序无关**，内容未变时只调 `TouchConnectorTable`，零 S3 写入、零图谱重刷！
- **为什么要 `SortStableFunc` 且 `if keyed && next.Key == cur.Key { continue }`？** 稳定排序保留“后写入者胜出”，与合并增量变更时的语义完全一致。
- **增量 `Merge` 时对未变更行原样拷贝字节**（真实代码见 `backend/snapshot/changes.go:507`）：不反序列化再重新序列化未变更的行，既极快，又能保证未变更行的 `RowHash` 100% 不漂移。

## 3.6 编排核心：`syncer.Run` 如何做全量/增量决策与租约保护

现在把上面所有部件在 `syncer/syncer.go` 里串起来（直接对应 `backend/syncer/syncer.go` 的主流程）：

```text
syncer.Run(ctx, sync)
├─ 1. 用 secretbox.Open(ciphertext, keyID, "connector:"+id) 解密凭证
├─ 2. 调用 kind.Discover(ctx, src) (ForSync=true)，发现最新表与列
├─ 3. readMode() 决策：走增量 (changes) 还是全量 (full)？
│     只有同时满足全部条件才走增量：
│     ① 非手动强制 full；② 已有 change_cursor；③ 至少一张表有主键且允许增量；
│     ④ 每张表都有 content_digest；⑤ 未超过定期对账周期 ReconcileEvery；
│     ⑥ 主键列没有发生变更（Schema Drift 自动退回全量！）
├─ 4a. 走增量 readChanges：
│     调用 reader.Changes(...) → 写入 ChangeSet → Merge 旧快照生成新快照 + Delta
│     若返回 ErrCursorExpired 或某表调用 w.Reset(...) → 自动无缝降级到全量！
├─ 4b. 走全量 readFull：
│     先调 reader.Start(...) 抢占水位/快照/CDC 槽
│     若实现 SnapshotKind 且 >1 张表 → 开启单一 RepeatableRead 快照
│     逐表写 snapshot.Writer → 比对 ContentDigest：
│       • 摘要与列都没变 → TouchConnectorTable（不写 S3！）
│       • 摘要变了 → 与旧快照 Compare 生成 changes 批次 → 上传 S3 → 事务更新表记录
├─ 5. 全部 DB 写入包裹在 withConnectorSyncLease 事务里（先 FOR UPDATE 核对 lease_owner）
└─ 6. 提交新游标 UpdateConnectorCursor，并为所有“真的有变更的表”标记下游本体 OweFoundryRefreshes！
```

### 走一遍：Acme Corp 同步两轮发生了什么

假设我们把 Acme Corp 的 6 张表接进来：

| 轮次 | 触发条件 | `readMode` 结论 | S3 写入 | `connector_change_batches` | 下游本体刷新 |
|---|---|---|---|---|---|
| 第 1 轮 | 新建连接器首次同步（`change_cursor = NULL`） | `full`（开启统一 PG 快照 + 导出 CDC 槽） | 上传 6 个 `.jsonl.gz` 快照（共 761 行） | `seq=1, kind='replace'` × 6 | 标记 `refresh_due_at` |
| 第 2 轮（无变更） | 10 分钟后定时触发 | `changes`（消费 WAL，0 条变更） | **0 次写入** | 无新批次 | 不触发图谱刷新 |
| 第 3 轮（客户更新了 1 张账单状态为 `paid`） | 定时触发 | `changes`（WAL 捕获 `invoices` 的 `INV-104` → 按主键回查完整行 → Merge 旧快照） | 上传 `invoices` 新快照 + 1 行 Delta 批次 | `seq=2, kind='changes', updates=1` | 标记 `invoices` 有变更 → 下游 GraphWorker 将做 1 行的 Diff Reload！ |
| 第 4 轮（客户给 `accounts` 加了列并改了主键） | 定时触发 | 检测到 `PrimaryKey` 变化 → 自动降级 `full` | 仅重写变化表 | `seq=3, kind='replace'` | 触发全量重建 |

### 检查点

把 `SyncWorker` 里的假实现替换成 `syncer.Run`，往 `docker-compose.yaml` 的 `acme-db` 里灌入两张测试表（`accounts`、`invoices`）并运行同步：
1. 首次同步后，SeaweedFS 桶里出现 `ws/.../accounts/<id>.jsonl.gz` 与 `invoices/<id>.jsonl.gz`，`connector_tables` 记录了精确的 `primary_key`、`row_count` 和 32 字节 `content_digest`。
2. 立刻再跑一次同步，日志打印 `digest unchanged, skipped upload`，S3 里没有产生新对象。
3. 在 Postgres 里 `UPDATE invoices SET status='paid' WHERE invoice_id='INV-1'`，再跑同步，`connector_change_batches` 精准生成一条 `updates=1` 的 Delta 批次。

**新的症状出现了**：现在数据库和 SaaS 的结构化表能稳定同步了，但业务人员手里还有大量 **CSV/Parquet 文件** 和 **非结构化文档（PDF 合同、Markdown/MDX 会议纪要）**——大文件如果先传给 Go 后端再转存 S3 会把后端内存打爆，PDF 解析器如果直接调 C 库一旦遇到畸形文件会把整个进程 segfault 崩溃。第 4 章，我们专攻文件源与文档解析流水线！
