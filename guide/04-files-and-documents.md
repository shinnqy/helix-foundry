# 第 4 章：文件源、非结构化文档与解析流水线

**上一章留下的问题**：关系库和 SaaS 表已经能同步为不可变快照，但企业知识还有一半躺在文件里：
- 业务人员直接上传的 CSV、TSV、JSON、Parquet 数据表，以及 S3 桶里带 Hive 分区目录（`year=2026/month=10/part-0001.parquet`）的大文件；
- 客户电话纪要（Markdown / MDX）、纯文本邮件（TXT）和合同附件（PDF）。

如果把文件上传和解析简单做成“HTTP multipart 上传 → 读进内存 → C 语言 PDF 库提取”，会立刻踩三个雷：
1. **带宽与内存爆炸**：几百 MB 文件经过后端中转会占满连接与内存；10 MB 的 `.gz` 压缩炸弹解压后能瞬间 OOM。
2. **文件结构千奇百怪**：S3 桶里混着 `_delta_log/`、0 字节占位符、不同列数的 JSON 行、Windows-1252 编码的 CSV，怎么自动推断表结构？
3. **解析器崩溃与高亮错位**：畸形 PDF 可能让进程崩溃；MDX 文档里夹杂 `import ...` 和 `{expr}` 代码块，如果直接删掉它们喂给 LLM，后面在原文里按字节偏移高亮引用时位置就全错位了！

**本章要回答**：如何做到“大文件直传 S3 不经后端”、“有界内存流式表推断”、“进程隔离的 PDF 提取”和“不破坏字节偏移的 MDX 脱敏”？

```text
先看哪一层要改：
front HTTP API      扩展    CreateDocument (签发 Presigned PUT) + CompleteUpload (校验并入队)
store               扩展    foundry_document_sets / foundry_documents / foundry_document_reads / foundry_document_purges
filesource          新建    Layout 对象键分组 + budgetReader 防炸弹 + 两遍流式 Scan/Rows
document            新建    S3 统一路径布局 + BlankMDX 字节保长脱敏
document/read       新建    Tables 转换 (.csv/.parquet → rows.jsonl.gz) + wazero WASM 沙箱 PDFium
DocumentWorker      新建    认领 foundry_document_reads，带崩溃循环熔断，读完唤醒等待中的图谱加载
```

## 本章任务卡

| | |
|---|---|
| **要解决什么** | 安全高效接入表文件和 PDF/MD/MDX 非结构化文档，统一转换为下游 Ontology Agent 可直接消费的 `.jsonl.gz` 或 `.txt` |
| **要实现什么** | Presigned PUT 直传校验流、`filesource.Layout` & `Scan`（类型格 + `budgetReader`）、`document/read`（表格转写 + WASM PDFium）、`document.BlankMDX`、`DocumentWorker` |
| **要调用什么** | `s3.PresignClient`、`IfNoneMatch: "*"`（`PutOnce`）、`hash/maphash`、`arrow-go/parquet`、`go-pdfium` + `wazero` |
| **为什么这样做** | 字节流不经过后端；一切解析在严格字节预算和 WASM 内存沙箱里跑；所有文本产物保留精确 UTF-8 字节偏移，为第 9 章原文高亮打好地基 |

## 4.1 大文件零中转：S3 Presigned PUT 直传与防泄漏设计

参考本项目 `backend/api/documents.go` 与 `backend/document/document.go`，每一份上传文档在 S3 里有固定的 4 种产物路径，全部挂在同一个前缀下（删除文档时按前缀清扫即可）：

```text
ws/<ws>/documents/<docID>/original                         ← 浏览器直传的原始文件
ws/<ws>/documents/<docID>/read/rows.jsonl.gz               ← CSV/TSV/Parquet 转写出的标准行文件
ws/<ws>/documents/<docID>/read/<mode>-<text_sha256>.txt    ← PDF 提取出的纯文本（页间用 \f 分隔）
ws/<ws>/documents/<docID>/extractions/<artifact>.json.gz   ← 第 6 章保存的 LLM 抽取制品（用于 $0 重放）
```

**三步上传状态机**（不经过 Go 后端中转一字节文件内容）：

```text
浏览器                           Foundry 后端                          S3 / SeaweedFS
  │ 1. POST CreateDocument        │                                         │
  │   (name, size, sha256, token) │                                         │
  ├──────────────────────────────►│ 锁工作区检查 client_token / sha256 去重   │
  │                               │ 插入 foundry_documents (pending_upload)  │
  │                               │ 签发 Presigned PUT (锁死 Content-Type、  │
  │◄──────────────────────────────┤   Content-Length、ChecksumSHA256)       │
  │                               │                                         │
  │ 2. HTTP PUT <presigned_url> (直接上传文件字节)                            │
  ├────────────────────────────────────────────────────────────────────────►│
  │                               │                                         │
  │ 3. POST CompleteUpload        │                                         │
  ├──────────────────────────────►│ 4. 流式 GetObject 校验实际大小与 SHA-256  │
  │                               ├────────────────────────────────────────►│
  │                               │ 5. 原子翻转 status='uploaded'             │
  │                               │    若为表格或 PDF → 插入 foundry_document_reads
  │                               │    若已被本体监听 → 触发图谱抽取任务       │
```

**为什么第 4 步还要服务端 `Verify` 一次？**
因为客户端传来的 `size` 和 `sha256` 不可信，而且部分兼容 S3 的对象存储不会强制校验所有签名头。流式过一遍 `GetObject` 算 SHA-256 只要几毫秒，就能把假文件、截断文件、错 MIME 类型彻底挡在门外。

而对于连接器同步产生的文档（Slack/Notion/Google Drive，`backend/syncer/documents.go`），还有一个巧妙的**防孤儿对象机制**：上传到 S3 **之前**，先把文档 ID 记进 `foundry_document_purges` 预约表；上传成功后再在 `PublishConnectorDocuments` 事务里把预约行领走。如果进程在上传后、提交前崩溃，后台清理任务过完宽限期就会根据预约表把 S3 里的孤儿文件删得干干净净！

## 4.2 文件源自动分组与两遍流式表推断（`filesource`）

无论是用户上传的 CSV/Parquet/JSON，还是 S3 连接器里的整个目录，都需要一套稳健的文件表引擎。本项目把它抽成了纯库 `backend/filesource/`，核心解决三个难题：

### 难题 1：S3 桶里一堆乱七八糟的文件，怎么知道哪些属于同一张表？（`filesource/layout.go`）

`Layout(prefix, fallback, listed)` 是一个纯函数，按顺序做四件事：
1. **过滤杂物**：跳过目录标记、0 字节文件、`.crc`/`.tmp`、隐藏的 `_`/`.` 段（但保留 Hive 分区 `k=v`）。
2. **识别并跳过湖表内部目录**：检测到 `_delta_log/`（Delta Lake）、`.hoodie/`（Hudi）或 `metadata/*.metadata.json` + `data/`（Iceberg）时明确跳过，避免把湖表的底层事务碎片当成业务表。
3. **剥离日期/分区目录并归一化“文件名家族”**：把 `orders/dt=2026-10-01/part-0001-a9f3.parquet` 和 `orders/dt=2026-10-02/part-0002-b8c1.parquet` 去掉 Hive 分区、UUID、数字后缀和 `part`/`chunk`/`shard` 等噪声词，自动归成一张表 `orders`，同时用 `Partitions(relKey)` 提取出 URL 解码后的分区列 `dt`（并把 `__HIVE_DEFAULT_PARTITION__` 还原成 `null`）。

### 难题 2：怎么防压缩炸弹（Zip-Bomb）和超长单行打爆内存？

参考 `backend/filesource/budget.go`，所有文件共享一个**解压字节预算读取器 `budgetReader`**，在进入 `encoding/json` 或 `encoding/csv` 之前就掐断超限流量：

文件：`filesource/budget.go`

<!-- file: filesource/budget.go -->

```go
package filesource

import (
	"errors"
	"io"
)

var ErrBudgetExceeded = errors.New("filesource: decompressed byte budget exceeded")

type Limits struct {
	MaxColumns         int   // 默认 1000
	MaxDepth           int   // 默认 64
	MaxRecordBytes     int64 // 默认 16 MiB（上传文档更紧：1 MiB）
	MaxDecompressed    int64 // 默认 4 GiB（上传文档更紧：256 MiB）
	MaxZstdWindowBytes int64 // 默认 128 MiB
}

type budget struct {
	remaining int64
}

func (b *budget) Reader(r io.Reader) io.Reader {
	return &budgetReader{r: r, b: b}
}

type budgetReader struct {
	r io.Reader
	b *budget
}

func (br *budgetReader) Read(p []byte) (int, error) {
	if br.b.remaining <= 0 {
		// 多探 1 字节：只有真的还有数据时才报超限，刚好等于上限时允许 EOF。
		var probe [1]byte
		n, err := br.r.Read(probe[:])
		if n > 0 {
			return 0, ErrBudgetExceeded
		}
		return 0, err
	}
	if int64(len(p)) > br.b.remaining {
		p = p[:br.b.remaining]
	}
	n, err := br.r.Read(p)
	br.b.remaining -= int64(n)
	return n, err
}
```

**逐行看 `budgetReader`：**
- **`remaining == 0` 时多探 1 字节**：如果预算刚好是 256 MiB，文件解压出来也刚好是 256 MiB，不能在最后一次 `Read` 还没读到 `io.EOF` 时就误报超限；多探 1 字节确认真的溢出才返回 `ErrBudgetExceeded`。
- **多文件共享同一个 `*budget`**：哪怕一个表拆成 200 个 `.gz` 分片，总解压量依然锁死在上限内。

### 难题 3：两遍流式扫描与类型格合并（`filesource/table.go` & `schema.go`）

为什么表文件要扫两遍？因为第 1 行里的 `amount` 可能是整数 `100`，第 5000 行突然冒出 `100.5`；或者第 1 行没有 `discount` 列，第 200 行突然出现。
- **第一遍 `Scan`**：流式扫过所有文件（自动识别魔数解压 `.gz`/`.zst`/`.bz2`；CSV 自动检测 UTF-8 / Windows-1252 与分隔符；JSON 自动区分数组/包裹对象/单对象/NDJSON），用**类型格（Type Lattice）**合并每一列的类型：

```text
          null
        /   |   \
      int  date  bool
       |    |
      dec  timestamp
       |
     float
        \   |   /
         string  (或 json 吸收嵌套对象/数组)
```

同时如果存在 `id` 列，用 8 字节 `maphash` 追踪去重（最多记 200 万行），若全部非空且唯一，自动推断 `PrimaryKey = ["id"]`！
- **第二遍 `Schema.Rows(ctx)`**：用 Go 1.23+ 迭代器 `iter.Seq2` 逐行流式吐出规范化 JSON（自动补齐 Hive 分区列），转写成 `rows.jsonl.gz` 后用 **`PutOnce`（S3 `IfNoneMatch: "*"`）** 写入，保证产物不可变。

## 4.3 进程隔离的 PDF 提取：为什么用 WebAssembly 跑 PDFium？

PDF 是出了名的“解析器杀手”——几十年历史标准、各种畸形嵌套字体与恶意流。如果在 Go 后端里用 CGO 直接链接 C++ PDF 库：
1. 一个损坏的 PDF 触发 C++ 空指针解引用或栈溢出，会直接 `SIGSEGV` 把整个 Go 后端进程连同所有正在跑的 Worker 一起干掉！
2. 跨平台交叉编译极其痛苦。

本项目 `backend/document/read/pdf.go` 给出了一个非常漂亮的现代解法：**把编译成 WebAssembly 的 PDFium（`go-pdfium` + `wazero` 运行时）跑在 Go 进程内，零 CGO，硬内存封顶！**

核心机制写出来非常直观：

文件：`document/read/pdf.go`

<!-- file: document/read/pdf.go -->

```go
package read

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

const (
	PDFMemoryLimitBytes = 512 << 20 // 每个 WASM 实例硬顶 512 MiB
	MaxPDFPages         = 500
	MaxPDFTextBytes     = 16 << 20
)

var (
	ErrPDFUnreadable = errors.New("pdf: unreadable, encrypted or scanned")
	ErrPDFTooLarge   = errors.New("pdf: exceeds page or text limit")
)

// PDFExtractor 封装了预编译好的 wazero PDFium 模块。
// 每次提取都创建一个全新的 WASM 沙箱实例：
//   1. WithMemoryLimitPages(512 MiB / 64 KiB) —— 内存超限直接 trap，绝不影响宿主 Go 进程；
//   2. WithCloseOnContextDone(true) + context.AfterFunc(ctx, instance.Kill) —— 超时立刻强杀；
//   3. 提取结束后销毁整个实例，彻底杜绝 C++ 内存泄漏！
type PDFExtractor struct {
	// 真实实现持有 *webassembly.Pool（go-pdfium/webassembly，底层为 wazero）。
	extractPages func(ctx context.Context, data []byte) ([]string, error)
}

func (e *PDFExtractor) Extract(ctx context.Context, pdfBytes []byte) (string, int, error) {
	pages, err := e.extractPages(ctx, pdfBytes)
	if err != nil {
		return "", 0, fmt.Errorf("%w: %v", ErrPDFUnreadable, err)
	}
	if len(pages) > MaxPDFPages {
		return "", len(pages), ErrPDFTooLarge
	}
	var out strings.Builder
	nonEmpty := 0
	for i, p := range pages {
		if i > 0 {
			// 用换页符 \f (0x0c) 拼页！第 9 章前端靠扫描 \f 位置精准反算每条引文在第几页。
			out.WriteByte('\f')
		}
		cleaned := normalizePageText(p)
		if cleaned != "" {
			nonEmpty++
		}
		out.WriteString(cleaned)
		if out.Len() > MaxPDFTextBytes {
			return "", len(pages), ErrPDFTooLarge
		}
	}
	if nonEmpty == 0 {
		// 扫描版纯图片 PDF 没有任何文本层，明确报 unreadable（"Scanned PDF"）。
		return "", len(pages), fmt.Errorf("%w: scanned PDF has no text layer", ErrPDFUnreadable)
	}
	return out.String(), len(pages), nil
}

func normalizePageText(s string) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	return strings.TrimSpace(s)
}
```

**逐行看 `pdf.go`：**
- **一页一 `\f`（Form Feed, `0x0c`）**：不要用 `"\n--- Page 2 ---\n"` 这种人工分隔符！人工分隔符会污染 LLM 抽取语境，还可能跟正文撞车；标准换页符 `\f` 既不干扰抽取，又能让第 9 章前端的 `sectionPages()` 毫秒级算出任意 UTF-8 字节偏移对应 PDF 的第几页。
- **崩溃循环防护（`foundry-document-worker` + `ClaimFoundryFileRead`）**：即便有了 WASM 沙箱，如果某份极端 PDF 每次都让进程被 OOM Killer 干掉怎么办？`ClaimFoundryFileRead` 在认领时检查：如果一个因租约过期而被重新认领的任务已经连续失效 `attempts >= MaxFoundryFileReadLapses`，**直接不跑它**，立即标记为 `failed (unsupported)` 并唤醒等待这份文档的图谱加载任务！

## 4.4 字节保长的 MDX 脱敏（`document/mdx.go`）

最后看一个极其巧妙的小函数：`document.BlankMDX`。

如果用户上传的文档是 `.mdx`（带有 `import Chart from './Chart'` 和 `<Alert count={1+2} />` 这种 JSX/JS 表达式），直接喂给 Ontology Agent 会让 LLM 把代码片段错抽成实体或属性；但如果直接把这些代码删掉，**原文字符位置就全偏移了**——Agent 返回“引文在字节 `[412, 468]`”，前端拿着 `[412, 468]` 去原始 MDX 文件里高亮时就会指驴为马！

本项目的解法（`backend/document/mdx.go`）：**把 MDX 里的 `import`/`export` 块和 `{...}` 表达式逐字节替换成等长的空格 `' '`（保留 `\r` 和 `\n` 换行符），同时小心跳过 YAML frontmatter、围栏代码块 ```` ``` ```` 和行内反引号代码！**

文件：`document/mdx.go`

<!-- file: document/mdx.go -->

```go
package document

// BlankMDX 用等长空格覆盖 MDX 中的顶层 import/export 语句与 {...} JSX 表达式，
// 保证 len(out) == len(in) 且每一行的起止字节偏移完全不变！
func BlankMDX(in []byte) []byte {
	out := make([]byte, len(in))
	copy(out, in)

	i := 0
	// 1. 跳过文件开头的 YAML frontmatter (---\n...\n---\n)
	if len(out) >= 4 && string(out[:4]) == "---\n" {
		i = 4
		for i < len(out) {
			if i+3 <= len(out) && string(out[i:i+3]) == "---" && (i == 0 || out[i-1] == '\n') {
				for i < len(out) && out[i] != '\n' {
					i++
				}
				break
			}
			i++
		}
	}

	inFence := false
	lineStart := true
	for i < len(out) {
		// 2. 围栏代码块（```）原样保留
		if lineStart && i+3 <= len(out) && string(out[i:i+3]) == "```" {
			inFence = !inFence
			for i < len(out) && out[i] != '\n' {
				i++
			}
			lineStart = true
			i++
			continue
		}
		if !inFence {
			// 3. 顶层 import / export 行抹成空格（保留换行符）
			if lineStart && (hasPrefixAt(out, i, "import ") || hasPrefixAt(out, i, "export ")) {
				for i < len(out) && out[i] != '\n' {
					if out[i] != '\r' {
						out[i] = ' '
					}
					i++
				}
				lineStart = true
				i++
				continue
			}
			// 4. 跳过行内代码 `...`
			if out[i] == '`' {
				i++
				for i < len(out) && out[i] != '`' && out[i] != '\n' {
					i++
				}
				lineStart = false
				i++
				continue
			}
			// 5. 花括号 JSX 表达式 {...} 按嵌套深度抹成空格（保留 \r \n）
			if out[i] == '{' {
				depth := 0
				for i < len(out) {
					c := out[i]
					if c == '{' {
						depth++
					} else if c == '}' {
						depth--
					}
					if c != '\r' && c != '\n' {
						out[i] = ' '
					}
					i++
					if depth == 0 {
						break
					}
				}
				lineStart = false
				continue
			}
		}
		lineStart = (out[i] == '\n')
		i++
	}
	return out
}

func hasPrefixAt(b []byte, i int, prefix string) bool {
	return i+len(prefix) <= len(b) && string(b[i:i+len(prefix)]) == prefix
}
```

### 走一遍 `BlankMDX`

假设原始 `.mdx` 会议纪要是：

```text
字节 0..27:  import Callout from './ui'\n
字节 28..72: Northwind promised {creditUSD} credit on TKT-1042.
```

经过 `BlankMDX` 后：

```text
字节 0..27:                            \n
字节 28..72: Northwind promised             credit on TKT-1042.
```

Agent 读到的文本干干净净没有代码噪音，抽取 `TKT-1042` 报出的偏移量是 `[69, 77]`；回到原始 `.mdx` 里切片 `orig[69:77]`，分毫不差正好是 `TKT-1042`！

### 检查点

1. 用 `curl` 走一遍 `CreateDocument → PUT presigned URL → CompleteUpload` 上传一份 `acme-q3-call.md` 和一份 `contract.pdf` 以及一份 `extra_tickets.csv`：
   - `extra_tickets.csv` 由 `DocumentWorker` 消费后，S3 里生成 `read/rows.jsonl.gz`（可直接像数据库表一样被 Ontology 映射）。
   - `contract.pdf` 在 WASM 沙箱里提取出 `read/standard-<sha>.txt`，页间用 `\f` 分隔。
   - 对 `BlankMDX` 写单元测试，验证 `len(BlankMDX(src)) == len(src)` 且正文子串起止下标完全一致。

**新的症状出现了**：现在我们手里已经齐备了结构化的同步表快照（第 3 章）和非结构化/表格文档（第 4 章）。但它们依然只是“物理原始数据”——`accounts.name`、`support_tickets.requester_id`、客户电话纪要里随口提的一句“Northwind”。怎么把这些物理表和自由文本统一成业务人员和 AI 都能精确理解、推理、验证的 **Ontology（本体）**？第 5 章，我们彻底拆解本体建模的每一块积木！
