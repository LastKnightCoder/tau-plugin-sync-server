# Cloudflare 上的 Tau 同步服务

把现有「实时同步服务」插件的服务器地址改为自己的 Worker 自定义域名，即可使用本服务。访问令牌、空间、资料库配对和自动同步设置与 [插件说明](/README.md) 相同；桌面端、移动端与插件均无需修改。它实现 [HTTP / WebSocket 协议](/docs/protocol-v1.md)，R2 保存对象字节，SQLite Durable Object 保存索引、变更日志与回收清单。

这是一套独立服务：依赖与锁文件全部位于本目录，插件 ZIP 仍只包含 `main.js` 与 `manifest.json`。无需 Go、Docker、独立数据库或 R2 S3 访问密钥。运行需要 Cloudflare 账号、已启用的 R2 和处于 active 状态的 Cloudflare DNS 域名。较大对象的摘要计算需要足够的 CPU 预算，建议使用 Workers Paid；费用同时取决于 Workers、DO SQLite、alarm 与 R2 的用量，休眠并不免除心跳唤醒费用。[Workers 限制](https://developers.cloudflare.com/workers/platform/limits/)

## 更新已有服务

`sync.taunote.app` 的生产配置保存在 `wrangler.production.toml`，访问令牌保留在 Cloudflare Secrets。维护该服务时，在本目录执行 `npx wrangler deploy --config wrangler.production.toml --keep-vars`，沿用原 Worker、域名、存储桶和 Durable Object。

保留原来的 `wrangler.toml`、Worker 名称、域名、R2 存储桶、Durable Object 和令牌。先备份索引和对应的 R2 对象，在原来的项目目录中更新代码和依赖，用原配置部署 Worker。不要重新创建桶或重复执行首次安装的迁移。支持文件清单的 Worker 可以继续搭配实时同步服务插件 0.3.0，无需重新配对。以后 Tau 在同一同步协议内新增兼容字段或表时，无需重新部署 Worker。新格式归档发布后，请勿降级到只认识旧归档的 Worker。

已登记设备在日常同步中逐台确认，离线设备不会因超时被移除。所有设备就绪后，服务先核实起始快照、设备记录和原始事件。旧快照已裁剪的资料库可能需要补传缺件。原件不足或同一设备发生凭据冲突时保留原有材料。切换按资料库进行，只有已登记的设备可以继续写入。首次登记沿用原空间的信任关系，请只向可信设备提供令牌。已切换的资料库请勿降级到不支持归档的 Worker。

归档和回收会增加 R2 读取、Durable Object 请求与 SQLite 读写。同一资料库的多个设备共用核验进度，分别确认授权和结果。小型事件和设备记录可并发读取。补传或更新过期的登记后，服务复用未变化的独立对象核验结果，重查分片依赖和当前目录。核验进度在一小时没有续查后过期。单个大字段及最终事务仍受运行环境的内存、CPU 与子请求限制。资源不足时检查无法完成，请查看 [Workers 限额](https://developers.cloudflare.com/workers/platform/limits/) 与 [Durable Objects 限额](https://developers.cloudflare.com/durable-objects/platform/limits/)。无需新增绑定、外部数据库或定时任务。

## 用自己的域名部署：五步

以下命令均在 `cloudflare/` 中运行，需要 Node.js 22 或更新版本。示例域名 `sync.example.com` 必须替换为你自己的子域名；这里没有真实域名、账号或令牌。

### 1. 安装独立依赖

```sh
cd plugins/tau-plugin-sync-server/cloudflare
npm ci
```

### 2. 配置域名并登录 Cloudflare

```sh
cp wrangler.toml.example wrangler.toml
npx wrangler login
```

编辑 `wrangler.toml` 的 `routes`，把 `pattern = "sync.example.com"` 换成自己的子域名，保留 `custom_domain = true`。`name` 是服务名称；`bucket_name` 要与下一步创建的桶一致。单账号无需在文件中填写 Account ID，多账号时按 Wrangler 提示选择目标账号。

不要使用 `/*` 路由，也不要把域名绑定到 R2 桶。Worker 是 HTTPS/WSS 入口，桶保持私有。目标子域名不能有冲突的 CNAME；Cloudflare 会为 Worker 创建 DNS 记录并管理证书，无需手工创建源站或证书。[Custom Domains](https://developers.cloudflare.com/workers/configuration/routing/custom-domains/)

### 3. 创建私有 R2 桶

```sh
npx wrangler r2 bucket create tau-sync-blobs
```

不要启用桶的公共访问，不要设置删除已完成对象的生命周期规则。若使用其他桶名，同步修改 `wrangler.toml` 中的 `bucket_name`。R2 binding 直接授权服务访问桶，不需要创建或配置 S3 Token。[创建 R2 桶](https://developers.cloudflare.com/r2/buckets/create-buckets/)

### 4. 创建访问令牌并保存为 Secret

```sh
openssl rand -hex 32
npx wrangler secret put TAU_SYNC_TOKEN
```

把生成的值保存在密码管理器中，在 `secret put` 的交互提示中粘贴同一个值，稍后也填入 Tau。首次设置时 Wrangler 可能询问是否创建同名 Worker，按提示创建。不要把令牌写入 `wrangler.toml`、URL、脚本参数或 Git。`TAU_SYNC_NAMESPACE` 默认是 `default`，可在配置文件的 `[vars]` 中修改。[Workers Secrets](https://developers.cloudflare.com/workers/configuration/secrets/)

需要多个令牌或空间时，使用 `npx wrangler secret put TAU_SYNC_TOKENS`，输入 JSON 对象，结构为 `{"至少32字节的随机令牌":["空间名","另一个空间"]}`。它与单令牌配置合并，同一个令牌以 `TAU_SYNC_TOKEN` 的单空间设置为准。不再使用单令牌时执行 `npx wrangler secret delete TAU_SYNC_TOKEN`。修改 Secret 会发布新版本，已有连接需要重新鉴权。

### 5. 部署并连接 Tau

```sh
npx wrangler deploy
curl --fail https://sync.example.com/healthz
curl --fail https://sync.example.com/readyz
```

首次部署会根据 `new_sqlite_classes` migration 创建 SQLite DO。保留 migration、`HUB` binding、类名 `SyncHub` 和代码中的单例名称；更新服务时继续运行 `npx wrangler deploy`，不要删除重建 DO 或桶。证书生效后，在两台 Tau 中填写服务器地址 `https://你的子域名/`、同一已授权空间与各自令牌，再按 Tau 的配对流程加入同一资料库。无需给 WS 单独填写地址。既有 Tau 复制功能的发布门禁仍按客户端规则生效。

这是部署到一套新的存储，并不会迁移 Go 服务上的已有数据。不要在已有设备间直接切到空服务后删除旧服务数据；按现有配对与完整核对流程确认数据完整后，再处理旧服务。

## 本地运行与验证

```sh
cp wrangler.toml.example wrangler.toml
cp .dev.vars.example .dev.vars
chmod 600 .dev.vars
npm ci
npm run dev
```

`wrangler dev --local` 使用本机 R2 与 SQLite DO，默认地址 `http://127.0.0.1:8787/`。本地测试不需要 Cloudflare 登录、域名或云端资源。`.dev.vars` 使用示例中的本地专用令牌，或填入自己生成的测试令牌；不要复用生产 Secret。`.wrangler/` 是本地持久状态，删除它会丢失本地对象和游标世代。

```sh
npm run check
npm test
npm run build
TAU_WORKSPACE=/absolute/path/to/editor npm run test:e2e
TAU_WORKSPACE=/absolute/path/to/editor npm run verify:plugin
```

`build` 仅执行 `wrangler deploy --dry-run`，不发布。契约测试使用 Miniflare 的真实 workerd、R2、SQLite DO 与 WebSocket。故障注入和时钟控制仅存在于测试入口 `test/worker.ts`，生产入口不会包含它。覆盖范围包括空间鉴权、路径校验、二进制与零字节对象、9 MiB 定长与 chunked 传输、不可变创建竞争、同字节幂等、分页、游标裁剪与换代、提交回执丢失、读取与回收竞争、回收重试、休眠恢复、心跳、失活、首帧期限、容量限制和应用日志脱敏。

E2E 另行启动真实 `wrangler dev --local` 进程，直接加载未修改的插件、桌面桥和两套 Tau 主库复制引擎，设置 5 分钟兜底轮询。验证首笔变更由 WS 唤醒、断线期间并发业务写入与真实 9 MiB 附件在重连 `connected` 后补齐、附件逐字节一致，以及批量删除。需要指定已有完整依赖和可用于当前 Node 的原生 SQLite 复制绑定的 Tau 工作区，不会修改其宿主代码。`verify:plugin` 在系统临时目录打包当前 SDK、注入插件副本，运行原插件测试和 build，并检查 ZIP 的精确清单；结束后删除临时目录，不改根插件的清单、锁文件或产物。

## 配置

未配置任何令牌时，服务保持部署就绪：健康检查仍检查存储可用性，HTTP 对象访问返回 `401`，WebSocket 鉴权失败以 `1008` 关闭。设置有效令牌后才开放对应空间的访问。

| 变量                        | 默认值 / 约束                                                  |
| --------------------------- | -------------------------------------------------------------- |
| `TAU_SYNC_TOKEN`            | 启用访问时配置；随机令牌至少 32 个 UTF-8 字节，无 CR/LF        |
| `TAU_SYNC_TOKENS`           | 可替代或补充单令牌；JSON `token → namespace[]`                 |
| `TAU_SYNC_NAMESPACE`        | `default`，仅用于单令牌；空间为 1–128 个字母、数字、`_` 或 `-` |
| `TAU_SYNC_RETENTION`        | `168h`；只裁剪日志，不删除当前对象                             |
| `TAU_SYNC_AUTH_TIMEOUT`     | `5s`                                                           |
| `TAU_SYNC_HEARTBEAT`        | `15s`                                                          |
| `TAU_SYNC_IDLE_TIMEOUT`     | `45s`，必须大于心跳周期                                        |
| `TAU_SYNC_MAX_OBJECT_BYTES` | `100663296`（96 MiB），允许降低，不能高于 96 MiB               |
| `TAU_SYNC_RATE_LIMIT`       | `500`，每秒每来源 IP；最多 `100000`                            |
| `TAU_SYNC_MAX_CONNECTIONS`  | `1024`，含尚未鉴权连接；最多 `100000`                          |

时长支持 `ms`、`s`、`m`、`h` 及组合（例如 `1m30s`），精度为毫秒。应用层请求头上限 16 KiB、批量删除正文上限 2 MiB、单批不超过 256 个不重复 key、WS 文本帧上限 4096 字节。对象流传输期限为 5 分钟，与当前插件的大对象请求预算一致。Cloudflare 边缘自身会先执行套餐的请求大小、CPU 与速率限制，其拦截响应可能不同于应用的 JSON 错误；测试本地预算不等于已验证云端套餐额度。

与 Go 服务相比，本服务主动降低对象上限到 96 MiB，以适应 Cloudflare 小套餐的请求上限；不处理进程信号，服务更新或平台断开由客户端重连补拉。它只读取 Cloudflare 提供的 `CF-Connecting-IP` 做有界的实例内速率限制，不读取 `X-Forwarded-For` 或 `X-Real-IP`；本地仿真缺少该字段时共享本地额度。DO 休眠或重启会重置速率窗口，公共入口如需更严格的限流可再配置 Cloudflare WAF。客户端和业务同步协议均未改变。

## 存储、恢复与运维

所有 namespace 共享一个 `SyncHub`，因为 `/v1/ws` 的 namespace 只能在握手后的首帧里取得。连接鉴权后由 attachment 保存 namespace、活动时间和下一次通知期限。连续变更先立即唤醒，再由 alarm 合并补发，休眠后仍保留待发状态；Header 鉴权的待认证状态只保存摘要，绝不保存原始令牌。`acceptWebSocket` 和事件处理方法支持休眠恢复，没有 DO 常驻计时器。alarm 同时调度首帧期限、ping、失活、日志保留期和 GC；没有连接及待维护数据时不安排 alarm。心跳依然会周期性唤醒已连接的 DO。[Hibernation API](https://developers.cloudflare.com/durable-objects/best-practices/websockets/)

上传前，DO 登记一项有期限的上传版本；Worker 在背压下计算真实字节数和 SHA-256。定长请求经 `FixedLengthStream` 写入 R2，chunked 请求用一个 5 MiB 缓冲顺序上传 multipart，结束后再提交轻量元数据。普通上传流不经过 DO，归档核验时 DO 按需从 R2 读取并验证对象。普通上传不会整体加载到 Worker 内存。并发请求共享 Worker 的平台内存预算，部署容量仍需根据真实负载评估。[R2 Workers API](https://developers.cloudflare.com/r2/api/workers/workers-api-reference/)

元数据替换、递增 seq、变更记录及旧版本回收清单在同一 SQLite 事务内提交。幂等与冲突版本也进入回收队列。提交结果不明时，由 DO 核对引用后回收，Worker 不直接删除可能已经提交的版本。读取期间的短租约保护已选版本，直到 R2 打开对象；GC 仅删除没有元数据引用、上传租约或读取租约的版本，失败留队重试。失联上传的登记到期后也会回收；R2 自身会清除长期未完成的 multipart 上传。不要手工按对象年龄清理 `blobs/`，活对象可以很旧。

序号全局递增，日志与裁剪水位按 namespace 隔离。首次 `changes` 返回当前位置，随后按 seq 分页；过期、超前或旧世代位置要求完整核对，跨空间及格式错误位置被拒绝。普通更新和休眠保留 generation。索引与 R2 必须作为一套持久状态维护；R2 副本不能替代 SQLite 索引。迁移、备份或灾难恢复前保留两者的一致副本，不要重用失去索引的 DO 作为旧服务继续写入。

`/healthz` 表示有效配置下服务可响应，`/readyz` 同时检查 DO SQLite 和 R2；`/metrics` 需要 HTTP 令牌与空间 Header，只返回全局连接、请求、错误及上传/下载字节数，不返回空间和对象内容。字节数统计成功接纳的上传及已打开的完整下载正文大小；取消中的网络实际流量以 Cloudflare 计量为准。连接数包含未认证连接，关闭中的连接不计入。

默认应用日志仅包含 `event`、`code`、`status`。示例关闭 Workers observability，避免平台访问日志收集用户误放进 URL 的凭据；本地 Wrangler/Miniflare 开发日志仍可能打印路径，不应采集生产请求。也不要启用记录首帧、Header 或业务正文的代理日志。单个 DO 是控制面吞吐和容量边界，不能在不改变首帧鉴权协议的前提下按 namespace 预分片；容量不足时应先评估该边界。

### 临时排查归档

归档诊断默认关闭。需要观察当前请求时，给 `wrangler versions upload` 增加 `--define TAU_ARCHIVE_DIAGNOSTICS:true`，按原流程核对绑定并发布。通过 `wrangler tail` 仅提取 `archive_scan` 应用消息，不保存完整请求。恢复普通构建即可关闭。该选项不改变 HTTP 协议、持久状态或回收条件。

- 按 `library` 和 `job` 短摘要对照同一范围。重复核验相同范围时摘要相同，用 `transition` 区分新一轮 `start`、续跑 `resume`、并发重叠 `overlap` 和补查新增文件 `gap`。核验未通过时查看 `outcome` 和 `stage`。
- `files` 统计本批实际尝试核对的对象类别，`reads` 和 `bytes` 包括关联读取，`getMs` 统计等待 R2 返回对象的时间，重叠区间只算一次，`peak` 是本批同时发出的读取峰值，`elapsedMs` 包含读取正文和验证。每个实例至多每分钟抽查一次索引，`checked` 与 `remaining` 是当时仍在目录中的已检查和待检查对象数。超过 25,000 个对象时只显示 `limited`。抽查增加索引读取，不额外读取 R2。
- 设备编号从 1 开始，按照该轮成员的设备标识升序排列。`requester` 表示登记或查询设备，`owner` 表示当前已领取任务的设备，`committedBy` 按已提交任务当时的成员列表编号。核验期间可能还没有负责人。
