# Tau 实时同步服务（Tau Sync Server）

**Tau 实时同步服务** 是一套完全由你自己掌控的自部署同步方案，包含 **Tau 客户端插件** 与 **轻量级同步服务端**。

相比 WebDAV / S3 等定时轮询网盘，本服务通过 **WebSocket 实时推送** 通知所有在线设备，修改通常在数秒内即可同步到电脑和手机；手机切回前台时也会自动补齐后台期间的改动。

- **数据完全归你所有**：服务端保存同步对象和变更索引。启用受控归档时，服务会读取并校验归档内的记录和依赖。请妥善保护服务器上的数据和备份。
- **零门槛多方案部署**：一套客户端插件同时兼容 **Docker / NAS**、**裸机脚本** 与 **Cloudflare Workers + R2**，想用哪种随时切换。
- **兼容版本要求**：Tau 桌面端 `≥ 0.77.0`、移动端（iOS / Android）`≥ 0.12.0`。

从 Tau 桌面端 `0.77.11` 和插件 `0.2.0` 起，配合支持远端核验的同步服务，桌面端在整理归档时可以批量核验未变化的分页，减少重复下载。旧服务不支持批量核验时会回退到逐页核验或下载原件校验。更新插件后沿用原有服务器地址、令牌和空间，无需重新配对。

---

## 目录

- [一、选择适合你的部署方式](#一选择适合你的部署方式)
- [二、部署前必读（两件最重要的事）](#二部署前必读两件最重要的事)
- [三、服务端部署教程](#三服务端部署教程)
  - [场景 1：Cloudflare Workers + R2（免服务器、零运维）](#场景-1cloudflare-workers--r2免服务器零运维)
  - [场景 2：云服务器 Docker 部署 + HTTPS 反向代理](#场景-2云服务器-docker-部署--https-反向代理)
  - [场景 3：NAS Docker 部署与宿主机数据目录](#场景-3nas-docker-部署与宿主机数据目录)
  - [场景 4：直接脚本部署与数据目录（无 Docker）](#场景-4直接脚本部署与数据目录无-docker)
  - [场景 5：局域网部署（不暴露公网）](#场景-5局域网部署不暴露公网)
  - [场景 6：内网穿透（无公网 IP 外网随时同步）](#场景-6内网穿透无公网-ip-外网随时同步)
- [四、在 Tau 中安装与配置](#四在-tau-中安装与配置)
- [五、进阶配置：多空间隔离、环境变量与备份升级](#五进阶配置多空间隔离环境变量与备份升级)
- [六、常见问题排查](#六常见问题排查)
- [七、开发与协议](#七开发与协议)

---

## 一、选择适合你的部署方式

| 你的环境 | 推荐方案 | 是否需要服务器 | 是否需要域名 | 特点 |
| --- | --- | --- | --- | --- |
| 没有服务器，想省心零运维 | **[Cloudflare Workers + R2](#场景-1cloudflare-workers--r2免服务器零运维)** | 不需要 | 需要（托管在 Cloudflare） | 无需维护机器、自带 HTTPS 与全球边缘接入（建议 Workers Paid） |
| 有云服务器（VPS / 阿里云 / 腾讯云等） | **[Docker + Caddy / Nginx](#场景-2云服务器-docker-部署--https-反向代理)** | 需要 | 需要 | 单容器运行、内存占用极低、支持高达 128 MiB 单对象 |
| 家里有 NAS（群晖 / 飞牛 / 极空间 / 威联通等） | **[NAS Docker](#场景-3nas-docker-部署与宿主机数据目录)** | 自有 NAS | 推荐（或用 Tailscale） | 数据落在自家硬盘，搭配 NAS 备份与穿透随时访问 |
| 不想装 Docker，想在 Linux / macOS 直接运行 | **[脚本启动 + systemd](#场景-4直接脚本部署与数据目录无-docker)** | 自有主机 | 公网需配 HTTPS | 零 CGO 单二进制文件，目录结构清晰 |
| 只在家里/公司内网同步，不暴露公网 | **[局域网部署（Tailscale / 内网域名）](#场景-5局域网部署不暴露公网)** | 自有主机 / NAS | Tailscale 免域名 | 零公网端口暴露，局域网极速同步 |
| 家里电脑/NAS 没有公网 IP，出门也要同步 | **[内网穿透](#场景-6内网穿透无公网-ip-外网随时同步)** | 自有主机 / NAS | 按穿透方案而定 | 支持 Cloudflare Tunnel、Tailscale Funnel、frp |

---

## 二、部署前必读（两件最重要的事）

1. **必须提供受信任的 HTTPS 地址**
   - 为保护访问令牌与同步数据，Tau 客户端**强制要求填写 `https://` 地址**（WebSocket 会自动复用同一地址走 `wss://`，**无需单独配置 WS 地址**）。
   - 仅本机测试地址（`http://127.0.0.1`、`http://localhost`）允许明文 HTTP；**直接填写 `http://192.168.x.x:8080` 或手机不信任的自签名证书会被客户端拒绝**。
2. **生成独立的随机访问令牌（Token）**
   - 访问令牌长度**至少 32 个字符**，请用以下命令生成并保存到密码管理器，不要复用其他网站密码：
     ```sh
     openssl rand -hex 32
     ```
   - 切勿将令牌拼接在 URL 里、写进 Git 仓库或打印在反向代理日志中。

---

## 三、服务端部署教程

> 自有服务器、NAS、局域网、内网穿透和脚本部署均使用本仓库的 Go 服务端（`server/`）；Cloudflare 使用独立的 Serverless 实现（`cloudflare/`）。两者均支持普通同步与[自动归档](#受控归档)。

先获取仓库代码（所有方式通用）：

```sh
git clone https://github.com/LastKnightCoder/tau-plugin-sync-server.git
cd tau-plugin-sync-server
```

---

### 场景 1：Cloudflare Workers + R2（免服务器、零运维）

适合没有云服务器、希望通过 Cloudflare 全球网络同步的用户。对象字节保存在你自己的私有 **R2 存储桶**，索引与 WebSocket 连接由 **SQLite Durable Object** 托管。

**前置条件**：
- 一个 Cloudflare 账号，已开启 **R2**；
- 一个已托管在 Cloudflare DNS 且状态为 Active 的域名；
- 建议使用 **Workers Paid** 套餐（较大对象的校验计算需要足够 CPU 时间，单对象上限为 **96 MiB**）；
- 本机已安装 Node.js 22+。

**五步完成部署**：

```sh
cd cloudflare

# 1. 安装依赖并复制配置模板
npm ci
cp wrangler.toml.example wrangler.toml

# 2. 登录 Cloudflare
npx wrangler login
```

编辑 `wrangler.toml`，将 `routes` 中的 `pattern = "sync.example.com"` 改为你自己的子域名（保留 `custom_domain = true`，不要写 `/*`，也不要把域名绑到 R2 桶）。

```sh
# 3. 创建私有 R2 桶（名称需与 wrangler.toml 中的 bucket_name 一致）
npx wrangler r2 bucket create tau-sync-blobs

# 4. 生成随机令牌并写入 Workers Secret（按提示粘贴生成的令牌）
openssl rand -hex 32
npx wrangler secret put TAU_SYNC_TOKEN

# 5. 部署并验证健康状态
npx wrangler deploy
curl --fail https://sync.example.com/healthz
curl --fail https://sync.example.com/readyz
```

看到两个接口都返回正常响应后，即可直接跳到 [四、在 Tau 中安装与配置](#四在-tau-中安装与配置)。
> 更多高级配置（多空间令牌、本地调试、限流与运维细节）请参阅 [Cloudflare 完整部署指南](https://github.com/LastKnightCoder/tau-plugin-sync-server/blob/main/cloudflare/README.md)。

---

### 场景 2：云服务器 Docker 部署 + HTTPS 反向代理

适合有 Linux 云服务器和域名的用户（需已安装 Docker Engine 与 Docker Compose 插件）。

#### 1. 配置环境变量并启动容器

```sh
cp .env.example .env
chmod 600 .env
openssl rand -hex 32
```

编辑 `.env`，将刚生成的随机串填入 `TAU_SYNC_TOKEN=`（其他项保持默认即可），然后启动：

```sh
docker compose up -d --build
```

验证服务已就绪：

```sh
curl --fail http://127.0.0.1:8080/healthz
curl --fail http://127.0.0.1:8080/readyz
```

容器默认只监听宿主机的 `127.0.0.1:8080`，不会直接把明文端口暴露到公网；持久化数据默认保存在 Docker 命名卷 `sync-data` 中。

#### 2. 配置 HTTPS 与 WebSocket 反向代理

将域名（例如 `sync.example.com`）的 DNS A 记录解析到你的服务器 IP，然后任选一种反向代理：

**方式 A：Caddy（最推荐，自动申请与续签 HTTPS 证书，原生支持 WebSocket）**

```caddyfile
sync.example.com {
    reverse_proxy 127.0.0.1:8080
}
```

**方式 B：Nginx（注意开启 WebSocket 升级头、放宽请求体与空闲超时）**

```nginx
server {
    listen 443 ssl http2;
    server_name sync.example.com;

    ssl_certificate     /path/to/fullchain.pem;
    ssl_certificate_key /path/to/privkey.pem;

    # 允许单对象上传（与服务端 TAU_SYNC_MAX_OBJECT_BYTES 默认 128 MiB 对齐）
    client_max_body_size 128m;

    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_http_version 1.1;

        # 必须：透传 WebSocket 升级头
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;

        # 大对象流式传输与 WebSocket 长连接保活（需大于 TAU_SYNC_IDLE_TIMEOUT 默认 45s）
        proxy_request_buffering off;
        proxy_buffering off;
        proxy_read_timeout 300s;
        proxy_send_timeout 300s;
    }
}
```

验证公网 HTTPS 入口：

```sh
curl --fail https://sync.example.com/healthz
curl --fail https://sync.example.com/readyz
```

---

### 场景 3：NAS Docker 部署与宿主机数据目录

适用于群晖（Synology）、飞牛（fnOS）、极空间、威联通（QNAP）、Unraid 等支持 Docker Compose 的 NAS。

#### 1. 准备宿主机数据目录（重要：注意权限）

为了方便在 NAS 文件管理器里查看和备份数据，建议把容器内 `/data` 直接挂载到宿主机目录（而不是仅用 Docker 命名卷）。

> **关键提示**：本镜像出于安全考虑以非 root 用户 **`UID 10001` / `GID 10001`** 运行。如果使用宿主机目录挂载，**必须提前把该目录所有者改为 `10001:10001`**，否则容器会因无写入权限而启动失败。

```sh
# 替换为你的 NAS 实际路径，例如群晖 /volume1/docker/tau-sync/data
mkdir -p /volume1/docker/tau-sync/data
chown -R 10001:10001 /volume1/docker/tau-sync/data
chmod 700 /volume1/docker/tau-sync/data
```

#### 2. 调整挂载与端口监听

准备 `.env`（填入 32+ 字符的 `TAU_SYNC_TOKEN`），如果反向代理（如群晖内置反代、Lucky 或另一容器）需要访问宿主机端口，保持 `TAU_SYNC_BIND=127.0.0.1`（反代在同一台 NAS 上）即可；若反代在局域网其他机器上，可改为 NAS 局域网 IP（如 `TAU_SYNC_BIND=192.168.1.10`）。

在 `docker-compose.yml`（或新建 `docker-compose.override.yml`）中将 `volumes` 指向你的宿主机目录：

```yaml
services:
  sync:
    volumes:
      - /volume1/docker/tau-sync/data:/data
```

启动服务：

```sh
docker compose up -d --build
```

#### 3. 宿主机数据目录结构说明

启动后，`/volume1/docker/tau-sync/data` 中会保存以下数据：

```text
data/
├── index.db          # SQLite WAL 索引、变更日志与空间元数据
├── index.db-wal
├── index.db-shm
└── blobs/            # 按内容哈希组织的同步对象字节文件
```

- **切勿手动按修改时间删除 `blobs/` 中的文件**（正常在用的历史附件可能很久没有修改）。
- **如何在 NAS 上配置 HTTPS 访问**：根据你是纯内网还是需要外网访问，继续看下方 [场景 5：局域网部署](#场景-5局域网部署不暴露公网) 或 [场景 6：内网穿透](#场景-6内网穿透无公网-ip-外网随时同步)。

---

### 场景 4：直接脚本部署与数据目录（无 Docker）

适合希望直接在 Linux / macOS 机器上以二进制运行的环境。只需要安装 **Go 1.26+**（无需 Node.js，无需 CGO）。

#### 1. 配置 `.env` 并指定数据目录

```sh
cp .env.example .env
chmod 600 .env
openssl rand -hex 32
```

编辑 `.env`，重点检查以下几项：

```ini
TAU_SYNC_TOKEN=这里填你生成的随机令牌
TAU_SYNC_NAMESPACE=default
# 仅监听本机回环，交由本机反向代理或内网穿透提供 HTTPS
TAU_SYNC_ADDR=127.0.0.1:8080
# 数据保存目录（默认是仓库根目录下的 .tau-sync-data，建议改为独立的绝对路径）
TAU_SYNC_DATA_DIR=/var/lib/tau-sync-data
```

确保数据目录存在且运行用户可写：

```sh
mkdir -p /var/lib/tau-sync-data
chmod 700 /var/lib/tau-sync-data
```

#### 2. 启动测试

```sh
./server/scripts/start.sh
```

脚本会自动读取根目录 `.env`（也可通过环境变量 `TAU_SYNC_ENV_FILE=/path/to/sync.env` 指定外部凭据文件），编译静态二进制到 `server/bin/tau-sync-server` 并在前台启动。按 `Ctrl-C` 或发送 `SIGTERM` 会优雅关闭连接并安全刷盘退出。

#### 3. 配置 systemd 后台常驻（Linux）

创建 `/etc/systemd/system/tau-sync-server.service`：

```ini
[Unit]
Description=Tau Realtime Sync Server
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/tau-plugin-sync-server
Environment=TAU_SYNC_ENV_FILE=/etc/tau-sync/sync.env
ExecStart=/opt/tau-plugin-sync-server/server/scripts/start.sh
Restart=on-failure
RestartSec=5
KillSignal=SIGTERM
TimeoutStopSec=15

[Install]
WantedBy=multi-user.target
```

启用并启动：

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now tau-sync-server
sudo systemctl status tau-sync-server
```

前端再配合 Caddy / Nginx / Tailscale / Cloudflare Tunnel 提供 HTTPS 入口即可。

---

### 场景 5：局域网部署（不暴露公网）

很多用户希望数据只在家里 Wi-Fi 或公司局域网内同步，不开放任何公网端口。

由于 Tau 客户端要求非本机地址必须使用 **受系统信任的 HTTPS 证书**（不能直接填 `http://192.168.1.100:8080`），推荐以下两种真正能在手机 iOS / Android 和电脑上无障碍运行的做法：

#### 方式 A：Tailscale Serve（最省心，免自有域名、免折腾证书）

1. 先按 [场景 3](#场景-3nas-docker-部署与宿主机数据目录) 或 [场景 4](#场景-4直接脚本部署与数据目录无-docker) 在你的电脑或 NAS 上启动服务，监听 `127.0.0.1:8080`。
2. 在该主机以及你的电脑、手机上安装并登录同一个 [Tailscale](https://tailscale.com/) 账号，并在 Tailscale 控制台开启 **MagicDNS** 与 **HTTPS Certificates**。
3. 在服务端主机上执行一条命令：
   ```sh
   tailscale serve --bg http://127.0.0.1:8080
   ```
4. Tailscale 会自动输出一个受 iOS / macOS / Windows / Android 原生信任的专属地址，例如：
   ```text
   https://my-nas.tail12345.ts.net/
   ```
5. 在 Tau 插件设置中直接填写这个 `https://` 地址即可。在局域网内 Tailscale 会自动走点对点直连，**不暴露公网端口，同时出门在外连着 Tailscale 也能顺手同步**。

#### 方式 B：自有域名 + 内网 IP 解析 + DNS-01 正规证书

1. 将你自己的一个二级域名（如 `sync.home.example.com`）的 DNS A 记录直接指向局域网内服务端 IP（如 `192.168.1.100`）。
2. 在 NAS 或局域网主机上使用 **Caddy（DNS 插件）**、**acme.sh** 或 **Lucky**，通过 **DNS-01 验证**申请正规的 Let's Encrypt 证书（无需开放 80/443 公网端口）。
3. 反向代理将 `https://sync.home.example.com` 转发到 `http://127.0.0.1:8080`（记得开启 WebSocket 支持）。
4. 局域网内的电脑和手机直接填 `https://sync.home.example.com` 即可，无需安装任何自签名根证书。

---

### 场景 6：内网穿透（无公网 IP 外网随时同步）

如果你把服务端部署在家里 NAS 或个人主机上，没有公网 IP，但希望出门在外也能实时同步，可选以下任意一种穿透方式（均原生兼容 WebSocket）：

#### 方式 A：Cloudflare Tunnel（免费、免服务器、免公网端口）

1. 服务端先在本机正常启动并监听 `127.0.0.1:8080`。
2. 在 Cloudflare Zero Trust 控制台创建一个 Tunnel，在家里 NAS/主机上运行 `cloudflared`（Docker 或原生二进制均可）。
3. 在 Tunnel 的 **Public Hostname** 中添加一条规则：
   - **Subdomain / Domain**：`sync.example.com`
   - **Service Type**：`HTTP`
   - **URL**：`127.0.0.1:8080`（若 `cloudflared` 在同一 Docker Compose 网络内，可填 `sync:8080`）
4. Cloudflare 会自动提供公网 HTTPS 与 WebSocket 转发，直接在 Tau 中填写 `https://sync.example.com` 即可。

#### 方式 B：Tailscale Funnel（一条命令暴露公网 HTTPS）

如果已经在用 Tailscale，且希望未装 Tailscale 的设备也能连：

```sh
tailscale funnel --bg http://127.0.0.1:8080
```

即可获得公开可访问的 `https://<设备名>.<tailnet>.ts.net/` 地址。

#### 方式 C：frp + 公网服务器 HTTPS 反向代理

1. **家里内网机器**：运行 Tau Sync Server（监听 `127.0.0.1:8080`），在 `frpc.toml` 中将本机 `8080` 转发到公网服务器的本地端口（如 `18080`）：
   ```toml
   [[proxies]]
   name = "tau-sync"
   type = "tcp"
   localIP = "127.0.0.1"
   localPort = 8080
   remotePort = 18080
   ```
2. **公网服务器**：`frps` 仅绑定公网机回环地址监听 `18080`，再用 Caddy 或 Nginx 将 `https://sync.example.com` 反向代理到 `http://127.0.0.1:18080`（Nginx 务必配置 `Upgrade` / `Connection` 与长超时，参考 [场景 2](#2-配置-https-与-websocket-反向代理)）。

---

## 四、在 Tau 中安装与配置

服务端健康检查（`/healthz`、`/readyz`）通过后，按以下 4 步连接你的电脑和手机：

### 第 1 步：在所有设备上安装插件

在电脑和手机上分别打开 Tau 的 **插件中心**，搜索并安装启用 **「实时同步服务」**（要求桌面端 `≥ 0.77.0`、移动端 `≥ 0.12.0`）。

### 第 2 步：填写服务器连接并测试

- **电脑端**：打开 **设置 › 同步 › 选择同步服务 › 实时同步服务**
- **手机端**：打开 **我的 › 同步 › 选择存储服务 › 实时同步服务**

按以下说明填写三个字段：

| 界面字段 | 填写说明 | 示例 |
| --- | --- | --- |
| **服务器地址** | 服务端完整 HTTPS 地址（勿包含令牌或查询参数） | `https://sync.example.com` |
| **访问令牌** | 你部署时生成并配置在服务端的随机令牌 | `a1b2c3...`（至少 32 位） |
| **空间** | 可选，与服务端授权的空间名称一致；留空默认使用 `default` | `default` |

填写完成后，电脑上点击 **保存并测试**，确认连接正常且实时推送可用，再点击 **设为同步服务**。手机上点击 **保存**，确认 HTTPS 已连通且实时推送可用，再点击 **设为当前**。

### 第 3 步：在第一台主设备开启增量同步

1. 回到同步主页面，同步方式选择 **增量同步（Beta）**。
2. 点击 **启用增量同步**。
   - 首次开启前，Tau 会自动在本地 `backup/before-incremental-sync.db` 为你的资料库保留一份完整备份；若磁盘空间不足导致备份失败会中止启用，确保原资料安全。
3. 等待初始准备和上传完成，状态变为 **实时同步已连接**。

### 第 4 步：其他设备扫码或粘贴配对码加入

> **重要**：不要在两台各自已有不同数据的设备上分别点击「启用增量同步」，相同服务器配置**不会**自动合并两份已有的独立资料库。正确流程是**第一台主设备开启，其他设备通过配对加入**。

1. 在已开启同步的主设备上，点击 **添加其他设备**，展示配对二维码或复制配对码。
2. 在另一台设备（先配置同一个服务器地址与空间，普通空间沿用原令牌，手工分配令牌的空间用新设备的独立令牌）回到同步页，选择 **增量同步**，展开 **连接其他设备的资料库**。
3. 点击 **扫码配对**（手机端支持相机扫码或从相册选图）或粘贴配对码，填写本机资料库名称后点击 **添加资料库**，等待进度条完成即可进入实时同步。

**推荐日常选项**：
- 开启 **自动同步**（实时推送在线时约秒级自动同步；若偶尔断网会自动降级定时轮询，恢复后自动重连补齐）。
- 开启 **打开或回到前台时立即同步**（手机端切回前台即可立刻拉齐最新修改）。
- 手机端 **附件下载方式** 建议保持默认的 **按需加载**，最省流量与手机空间。

---

## 五、进阶配置：多空间隔离、环境变量与备份升级

### 多令牌与多空间隔离（家庭 / 工作分开）

如果你想把「个人」和「工作」资料库隔离开，或者给家人各自独立的令牌，只需在服务端设置 `TAU_SYNC_TOKENS`（JSON 格式：`令牌 -> 允许访问的空间数组`），并清空不再使用的单令牌 `TAU_SYNC_TOKEN`：

```ini
TAU_SYNC_TOKEN=
TAU_SYNC_TOKENS='{"你的个人32位以上随机令牌":["personal"],"你的工作32位以上随机令牌":["work"],"家人的32位以上随机令牌":["family"]}'
```

- 每个真实令牌必须至少 **32 个 UTF-8 字节**，不得包含换行；
- 修改或撤销令牌后重启服务端（Cloudflare 需 `npx wrangler secret put TAU_SYNC_TOKENS`），旧连接会自动断开并要求重新鉴权。

### 环境变量速查（Go / Docker 服务端）

完整模板见 [.env.example](https://github.com/LastKnightCoder/tau-plugin-sync-server/blob/main/.env.example)：

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `TAU_SYNC_TOKEN` | 无 | 单令牌模式下的访问令牌（至少 32 字符） |
| `TAU_SYNC_NAMESPACE` | `default` | 单令牌模式对应的空间名（1–128 位字母、数字、`_`、`-`） |
| `TAU_SYNC_TOKENS` | 无 | 多令牌与多空间授权 JSON 映射，可替代或补充单令牌 |
| `TAU_SYNC_ARCHIVES` | 无 | 为指定的独立空间启用受控归档，配置方法见下文 |
| `TAU_SYNC_BIND` | `127.0.0.1` | Docker 宿主机绑定地址（公网请经 HTTPS 反代，不要裸露） |
| `TAU_SYNC_PORT` | `8080` | Docker 宿主机映射端口 |
| `TAU_SYNC_ADDR` | `127.0.0.1:8080` | 脚本直接启动时的监听地址（Docker 内固定 `:8080`） |
| `TAU_SYNC_DATA_DIR` | `.tau-sync-data` | 脚本直接启动时的数据目录（Docker 内固定 `/data`） |
| `TAU_SYNC_ENV_FILE` | `.env` | 自定义凭据文件路径，可将密钥放在仓库外 |
| `TAU_SYNC_RETENTION` | `168h` | 变更日志保留时长（仅裁剪历史游标日志，不会删除当前对象） |
| `TAU_SYNC_MAX_OBJECT_BYTES` | `134217728` | 单对象大小上限（默认 128 MiB；Cloudflare 上限为 96 MiB） |
| `TAU_SYNC_AUTH_TIMEOUT` | `5s` | WebSocket 连接首帧鉴权超时 |
| `TAU_SYNC_HEARTBEAT` | `15s` | WebSocket 服务端心跳间隔 |
| `TAU_SYNC_IDLE_TIMEOUT` | `45s` | WebSocket 空闲断开超时（必须大于心跳间隔） |
| `TAU_SYNC_RATE_LIMIT` | `500` | 单来源 IP 每秒请求上限 |
| `TAU_SYNC_MAX_CONNECTIONS` | `1024` | 最大同时 WebSocket 连接数 |

### 受控归档

**日常使用只需升级，不用更改原来的服务器地址、空间、令牌或配对。** 下面先介绍普通空间如何自动升级，再介绍需要管理员单独分配令牌的手工方案。手工方案已在使用的空间沿用原设置。

#### 普通空间自动升级

1. 先备份服务端资料，再更新原有 Go 服务或 [Cloudflare Worker](cloudflare/README.md#更新已有服务)，以及各设备上的 Tau 和实时同步服务插件。可以分批升级。反向代理需允许 `POST /v1/archive` 并透传 `Authorization`、`X-Tau-Namespace`、`X-Tau-Automatic`、`X-Tau-Device` 与 `X-Tau-Archive`。请勿记录这些凭据或转发到其他服务。
2. 各设备在正常同步时用原来的空间令牌确认身份，并在本机单独保存该设备的专用凭据。首次登记沿用原空间的信任关系，请仅向可信设备提供空间令牌。服务依据云端已有的进度声明和事件核实设备名单。旧端仍在使用、已登记的设备离线、或同一身份出现不同凭据时，继续沿用兼容同步。没有离线超时移除机制。新版设备通过旧路径加入时，在安装前为该库预留 15 分钟以发布首次进度。临时等待结束不会移除任何已登记设备。
3. 所有仍在用的设备都升级并确认进度后，服务逐库核对原件。旧快照整理过的库可能重新上传部分原始检查点和事件，短期增加流量和空间占用。中断后可重试。缺少证据时保留旧恢复路径。核实后，只有已登记的设备可以继续写入该资料库。其他资料库及同一空间内的覆盖同步不受影响。
4. 归档只处理每台未移除设备都已确认的范围。新起点发布且回读验证通过，服务检查新起点、仍在上传和需要保留的内容，再回收不再使用的历史文件。索引删除后，物理文件在后台清理。SQLite 可复用空页，索引文件大小可能暂时不变。

**异常情况。** 从未在云端登记过的离线设备、丢失本机凭据的设备或恢复出来的旧副本，可能无法在切换后继续同步。本地原件会保留。先备份并核对未同步修改，再决定如何重新加入。不要复制另一台设备的凭据。主动移除设备后，该设备若重新配对，会从云端重新建立资料库，原来的未上传修改不会补传。新增设备继续用原空间配置和最新配对码。

自动升级不需要设置 `TAU_SYNC_ARCHIVES`。服务端会读取并验证归档记录和依赖，处理大型资料库期间同一实例的其他请求可能变慢。Go 部署只允许一个服务进程使用同一个数据目录。需要恢复备份时，先停止所有同步，完整保留当前资料和配置，再在隔离环境核对备份。禁止用旧服务打开已经完成切换的数据目录。

#### 管理员手工配置独立空间（仅 Go 服务）

仅当需要自行维护设备名册、逐台分配令牌时使用。此模式要求**一个资料库独占一个空间**，建议使用专门的 Go 实例。不要给已自动切换的空间再设置手工配置。以下导入限制、专属令牌和邀请令牌仅适用于手工模式。

**先核对能否迁移**

1. 在原空间让所有准备保留的设备完成同步，核对设备列表和资料。分别升级服务端、各设备的 Tau 和插件，确认均支持受控归档。先保持普通配置，停止编辑与自动同步，再停止服务。完整备份数据目录和旧配置，保留各端原库。先在隔离副本上试运行。
2. 核对空间里只含同一资料库的原件。同步对象中，`peers/` 下每台设备最新的水位声明（`kind=watermark`）给出该设备的 `actor`、资料库 `source`、`epoch`、`checkpoint`、规则 `profile`、`schemaRevision` 和 `protocolEpoch`。取当前规则，不要拿显示名称代替设备身份。按有效退役声明排除已移除设备，逐台和实际设备清单对账。不能只列在线设备。
3. 核对原始 `checkpoint.json` 的 `header.id` 等于 `checkpoint`，并确认原始事件序列完整。已有旧快照且部分原件被裁剪、不同步的目录混放、身份冲突或无法完整核对的资料库，继续用普通同步。服务会拒绝不满足条件的接管，不能通过缩减名册或手工删文件排除错误。

**配置与启用**

在服务器的私有环境文件中分别设置以下两个 JSON 变量。示例中的尖括号均为占位符。为每台设备单独生成至少 32 字符的新随机令牌，令牌只能授权这一个空间。旧共享令牌不能用于受控空间。请勿把令牌、同步对象或备份发给他人。

```ini
TAU_SYNC_TOKENS='{"<电脑令牌>":["personal"],"<手机令牌>":["personal"],"<邀请令牌>":["personal"]}'
TAU_SYNC_ARCHIVES='{"personal":{"scope":{"source":"<资料库标识>","epoch":"<本轮同步标识>","checkpoint":"<原始检查点标识>","profile":"<当前规则的64位小写十六进制摘要>","schemaRevision":1,"protocolEpoch":1},"members":["<电脑actor>","<手机actor>"],"tokens":{"<电脑actor>":"<电脑令牌>","<手机actor>":"<手机令牌>"},"inviteTokens":["<邀请令牌>"],"importExisting":true,"allowCollection":false}}'
```

- `schemaRevision` 填实际规则编号。当前支持的归档协议为 `protocolEpoch=1`。若原始规则和当前规则不同，在该空间内与 `scope` 同级填写 `"dataScope":{"schemaRevision":<原始编号>,"profile":"<原始摘要>"}`。摘要发生变化时还要填写 `"schemaHistory":"<规则历史摘要>"`，它对应 `schema-history/<摘要>.json`，必须能从原始规则连续核对到当前规则。服务保留这些见证。
- 个别设备曾经过主升级路径跳过的版本时，可用 `"additionalProfiles":[{"schemaRevision":<中间编号>,"profile":"<对应摘要>"}]` 列出。仅限原始编号和当前编号之间的版本。每个版本都要保有原件 `profiles/<摘要>.bin` 和指向同一原始范围的 `schema/epoch-1/<编号>/<摘要>.json`。这些规则仅用于识别历史记录，设备需按当前规则确认进度。
- `importExisting:true` 只在首次接管已有空间时使用。空空间省略此项，只在已知准确资料库范围、初始成员和凭据时启用。已接管后，成员以服务器持久记录为准，修改配置里的 `members` 不能移除设备。
- 重新启动服务，逐台改用各自令牌、恢复正常同步并核对内容。反向代理需放行 `POST /v1/archive`，并透传 `Authorization`、`X-Tau-Namespace` 和 `X-Tau-Archive`。旧版客户端不能再写这个空间，仍可在本地编辑。已接管空间须等全部保留设备在新协议下确认同步进度后才能归档。设备不在线就等待，离线时间不会自动触发移除或重新配对。
- `allowCollection:false` 暂停远端历史回收，回收请求会收到 HTTP 403。**本机仍可能切换起点并清理历史**。确认各端接续、独立恢复和备份正常后，设为 `true` 并重启，允许服务核对最新归档、未覆盖事件和正在加入的设备后清理旧对象。省略时允许远端回收。索引删除后文件在后台清理，SQLite 可复用空页，磁盘上的索引文件可能仍保持峰值大小。
- 新增设备时可选配 `inviteTokens`，每台设备使用一个全新令牌和最新配对码。邀请令牌能读取该空间，首次成功登记后绑定该设备，此后该设备继续使用它。移除设备前，先核实该机没有需要保留的本地修改。明确移除后，即使再次配置原凭据，也不能以原身份加入。要重新加入，使用新身份、新令牌和最新配对码，从云端重新建立本机资料库，原机未上传的修改不会补传。

**后续版本升级**

更新 Tau、实时同步服务插件和 Go 服务或 Cloudflare Worker 后，已启用自动归档的资料库在连接稳定时可以一次核对设备、云端变化和归档。无需修改配置或重新配对。支持分批更新，尚未全部升级时继续按原方式同步。

已启用归档的空间，请先将 Go 服务或 Cloudflare Worker 更新到支持文件清单的版本。沿用原来的地址、令牌和配对。已经安装的实时同步服务插件 0.3.0 可以继续使用。此后，Tau 在同一同步协议内新增兼容字段或表时，只需更新客户端。旧设备可分批更新，等所有保留设备都使用同一格式后，按共同进度发布新格式的归档。

如果先更新了 Tau，旧服务可能暂时拒绝新格式。此时仍可在本机编辑，请保留资料和待同步修改，更新原服务后继续同步。请勿删除原空间或重新配对。已发布文件清单的空间不能降级到只识别旧归档的服务。

**停用与回滚**

接管前验证失败，停服后恢复原配置，核对备份再重新开放普通同步。接管成功后，移除配置会封闭该空间。不要让旧服务直接打开已接管的数据目录，也不要把旧备份单独覆盖到运行中的服务或设备。需要回滚时，先停止各端同步，另外备份所有新修改，隔离恢复同一时间点的完整服务端数据、凭据配置和配套设备原库。回滚不会自动合并接管后新增的修改。

### 备份与升级

- **备份服务端数据（Docker / 脚本）**：请将整个数据目录（同时包含 `index.db` 与 `blobs/`）作为一套整体备份。建议先停服（`docker compose stop` 或 `systemctl stop tau-sync-server`）再复制，避免拷贝正在写入的 SQLite WAL 文件。
- **升级 Docker 服务端**：
  ```sh
  git pull
  docker compose up -d --build
  ```
- **停止容器**：使用 `docker compose down`（**切勿加 `-v`**，否则会直接删除 `sync-data` 命名卷中的全部数据）。
- **升级 Cloudflare 服务端**：进入 `cloudflare/` 执行 `git pull && npm ci && npx wrangler deploy`，不要删除重建 R2 桶或 Durable Object。

---

## 六、常见问题排查

**Q1：局域网里填写 `http://192.168.1.100:8080` 提示地址无效或必须使用 HTTPS？**
这是刻意的安全保护。客户端只允许 `https://` 地址或本机回环 `http://127.0.0.1` / `http://localhost`。局域网使用请参考 [场景 5：局域网部署](#场景-5局域网部署不暴露公网)（推荐 Tailscale Serve 或内网域名 + DNS-01 证书）。

**Q2：测试连接显示「HTTPS 已连通」，但「实时推送未打通」怎么办？**
说明你的反向代理或穿透通道没有正确转发 WebSocket：
- **Nginx**：确认已添加 `proxy_http_version 1.1;`、`proxy_set_header Upgrade $http_upgrade;`、`proxy_set_header Connection "upgrade";`，并且 `proxy_read_timeout` 大于 `TAU_SYNC_IDLE_TIMEOUT`（默认 45s）。
- **NAS 内置反代**（如群晖控制面板 › 登录门户 › 高级 › 反向代理）：需在「自定义标题」里新增 `WebSocket` 预设（即 `Upgrade` 与 `Connection`）。
- 即使 WebSocket 暂时未打通，Tau 仍会自动降级为按分钟定时同步，数据不会丢失。

**Q3：NAS 上挂载宿主机目录后容器反复重启、日志报 `/data` 权限拒绝？**
容器内进程以 UID `10001` 运行，请在宿主机对挂载目录执行 `chown -R 10001:10001 /你的数据目录` 后重启容器。

**Q4：配置好后点击测试连接返回 401（认证失败）？**
- 核对客户端填写的「访问令牌」与服务端 `.env`（或 Cloudflare Secret）完全一致，且前后无多余空格；
- 核对「空间」名称在服务端已授权（单令牌模式默认为 `default`，多令牌模式需在 `TAU_SYNC_TOKENS` 对应数组中包含该空间）；
- 检查是否修改了 `.env` 但忘记重启容器/服务。

**Q5：手机锁屏或退到后台时还会实时同步吗？**
受 iOS / Android 后台网络策略限制，手机仅在前台保持实时 WebSocket 连接。开启「打开或回到前台时立即同步」后，每次切回 Tau 都会第一时间补齐后台期间其他设备的所有改动。

**Q6：从自建服务器切换到 Cloudflare（或更换新服务器）会自动迁移数据吗？**
不会。新服务是一个全新的空存储空间，切换后不要急着删除旧服务数据；建议先在一台数据完整的主设备上重新同步到新服务，再让其他设备重新配对加入并确认无误。

---

## 七、开发与协议

- 客户端使用简明说明：[docs/plugin.md](https://github.com/LastKnightCoder/tau-plugin-sync-server/blob/main/docs/plugin.md)
- HTTP / WebSocket 协议规范、错误码与游标恢复：[docs/protocol-v1.md](https://github.com/LastKnightCoder/tau-plugin-sync-server/blob/main/docs/protocol-v1.md)
- Cloudflare 架构与运维细节：[cloudflare/README.md](https://github.com/LastKnightCoder/tau-plugin-sync-server/blob/main/cloudflare/README.md)

本地开发与校验命令：

```sh
# 插件检查、测试与打包
pnpm install --frozen-lockfile
pnpm check
pnpm test
pnpm build

# 在开发版 Tau 中本地安装插件（不会覆盖已有插件目录）
pnpm install:local

# Go 服务端测试与静态构建
cd server
go test -race ./...
CGO_ENABLED=0 go build ./cmd/tau-sync-server

# 双引擎端到端验收（需指定已构建原生 SQLite 复制端口的 Tau 工作区）
TAU_WORKSPACE=/absolute/path/to/editor pnpm test:e2e
```
