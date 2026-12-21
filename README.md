# 黑马点评 · Java 后端二次开发

第一次读源码，建议从 [V1～V3 学习与面试总复盘](docs/黑马点评V1-V3学习与面试总复盘.md) 开始。跟一笔订单看秒杀、支付和核销，再用故障案例和压测数据练习面试追问。

本项目从黑马点评教学项目的博主改造版迁移而来，用于学习后端业务实现、复现问题和验证个人改造。标签 `baseline-v1` 记录迁移起点，包含迁移前已有的修复和回归工具。后续通过提交差异、问题复现步骤和实际测试结果说明个人贡献。

## 项目结构

| 位置 | 内容 |
| --- | --- |
| [hm-dianping](hm-dianping/) | JDK 8、Spring Boot 2.3.12、MyBatis-Plus、Redis、Redisson、Lua、Caffeine 和 Spring Kafka |
| [compose.yaml](compose.yaml) | MySQL 8.0.34、Redis 7.2、Kafka 3.9.2 的本地环境 |
| [hmdp-nginx](hmdp-nginx/) | 静态页面、Nginx 配置和 Windows 启停脚本 |
| [regression](regression/) | PowerShell 7 回归入口与隔离环境配置 |

## 本地启动参考（Windows PowerShell）

准备 JDK 8、Maven、Docker Compose 和 Windows 版 Nginx。以下步骤针对本地开发。V3 从独立新卷重建的验证见 T14，已有开发卷升级尚未执行。

1. 在仓库根目录将 `.env.example` 复制为 `.env`，设置两个不同的本地密码。已有配置请保留。执行 `docker compose up -d`，用 `docker compose ps` 检查依赖状态。新建空 MySQL 数据卷时会导入[初始化 SQL](hm-dianping/src/main/resources/db/hmdp.sql)，其中含删表语句，勿在已有业务库执行。
2. 后端默认连接本机 3306 并使用 root。Compose 映射到 3307，应用用户为 hmdp。Compose 的环境文件不会自动传给本机 Maven。请在同一个 PowerShell 窗口执行以下命令，提示输入时填写 `.env` 中的 `MYSQL_PASSWORD`。

   ```powershell
   $env:SPRING_DATASOURCE_URL = 'jdbc:mysql://127.0.0.1:3307/hmdp?useSSL=false&serverTimezone=UTC&allowPublicKeyRetrieval=true'
   $env:SPRING_DATASOURCE_USERNAME = 'hmdp'
   $env:SPRING_DATASOURCE_PASSWORD = [System.Net.NetworkCredential]::new('', (Read-Host 'MYSQL_PASSWORD' -AsSecureString)).Password
   # 仅在本机演示时开启验证码登录，不发送真实短信
   $env:HMDP_DEMO_ENABLED = 'true'
   $env:SERVER_ADDRESS = '127.0.0.1'
   Set-Location hm-dianping
   mvn spring-boot:run
   ```

3. 将自行准备的 `nginx.exe` 放在 `hmdp-nginx` 下。在仓库根目录另开终端，运行 `.\hmdp-nginx\start-nginx.bat`，打开 [本地首页](http://127.0.0.1:8080/)。Nginx 将接口请求转发至 8081。结束后使用 `.\hmdp-nginx\stop-nginx.bat` 停止前端代理。

## T12 缓存一致性

新卷自动执行 [T12 迁移](hm-dianping/src/main/resources/db/t12-migrate.sql)。旧卷升级需另行审批，先停止写入并备份，再核对前置迁移和旧缓存格式。新版业务写入依赖失效任务表。

商铺详情和门店券列表通过令牌保护 Redis 回填。失效任务与业务写入一起提交，并在提交后执行删除，失败按任务重试。券列表保留三种查询模式，默认 MySQL，启用 Caffeine 时本地值最长保留 5 秒。详见 [T12 计划与实测](docs/T12-缓存一致性.md)。

## T11 商铺和社区

新卷由 Compose 在 T10 后执行 [T11 脚本](hm-dianping/src/main/resources/db/t11-migrate.sql)。旧卷不会自动更新，缺少点赞明细表时请勿启动新版。旧库必须另行审批，先停写、备份 MySQL 与 Redis、核对 T02～T10 前置版本。禁止在旧卷使用 hmdp.sql。

升级时先单独执行脚本开头的建表语句，按每篇笔记从 Redis 的 blog:liked:<笔记ID> 导出带分数的用户 ID，将毫秒时间按统一时区转为 liked_at 后导入。逐篇核对成员、用户、时间和总数，缺失或多余时停止。另查重复关注、孤立记录和未定评论状态。确认正常一级评论口径后用同一连接执行完整脚本，遇错即停，不使用强制继续。脚本会加索引并按可见评论重算计数。中断后核对已生效的 DDL 再重跑，必要时从备份恢复。旧 Redis 关注和点赞键不会被新版读取。

演示流程、权限与隔离测试见 [T11 记录](docs/T11-商铺和社区.md)。

## T10 核销与售后

新卷在 T09 后自动执行 [T10 迁移](hm-dianping/src/main/resources/db/t10-migrate.sql)。旧卷先核对 T09 及之前增量，备份、停止写入后再执行本次脚本。新版本查单会读新表，启动前须完成迁移。不要对已有卷执行初始化脚本。

在“我的订单 → 查看可用券”选单并出示核销码。商户在“门店发券”选择所属门店，粘贴并确认。付款起 30 天内可用，凭证至多有效 5 分钟，换码后旧码作废。仅在可信环境出示，勿分享截图。核销响应丢失可用原码重试，同店提示已核销时可让买家刷新核对。

已付未核销可在详情申请全额模拟退款，过期也可退。退款中禁止使用，不补库存、不恢复秒杀资格。沿用 hmdp.payment.jobs 调度开关。核对 tb_voucher_order、tb_order_redemption、tb_order_refund 和 tb_mock_payment。退款连续失败 8 次后进入 REVIEW，核对 RETRY 原因后由内部 OrderRefunds.retryReviewed(orderId) 原号重排。MISMATCH 须核对流水和金额，不自动重排。模拟结果仅在本库生效。见 [T10 任务记录](docs/归档/T10-核销与售后.md)。

## T09 模拟支付与关单

新卷自动执行 [T09 迁移](hm-dianping/src/main/resources/db/t09-migrate.sql)。旧库须先核对 T02、T03、T07、T08，备份并停止旧写入者，再单独执行增量脚本。旧订单不补截止时间，仅供查询。回补产生后旧 Lua 会误判库存，勿混跑或直接降级。

打开“我的订单”详情，本人可用空请求体 POST /voucher-order/{orderId}/pay 或 /cancel。模拟方式 pay_type=0，金额按订单快照（分），无真实资金。默认建单起 900 秒，截止时拒付。HMDP_PAYMENT_SECONDS 仅影响新单，请使用正整数。定时扫描默认开启，间隔 HMDP_PAYMENT_INTERVAL 默认 5000 毫秒。HMDP_PAYMENT_JOBS=false 会暂停过期扫描、库存同步和模拟退款核对，支付仍检查时限。

排查时按订单号核对 tb_voucher_order、tb_mock_payment、tb_order_return，再看 seckill:returned:券号、buyers 和库存。累计 8 次未完成转 REVIEW。人工核对后可通过内部 OrderJobs.retryReviewed(orderId) 重排，暂停的活动仍须独立核查。缺键时不要直接覆盖库存。见 [T09 任务记录](docs/归档/T09-支付与关单.md)。

## T08 商户发券与普通购买

新 Compose 卷按顺序执行 [T08 增量脚本](hm-dianping/src/main/resources/db/t08-migrate.sql)。旧卷升级前先备份，检查订单表字段、索引与历史订单关联。脚本不回填历史价格，不要重跑初始化脚本。未升级时普通购买、订单列表及详情无法正常使用。

绑定后从个人主页进入商户管理，选择门店发布普通券或秒杀券。表单金额单位为元，接口单位为整数分。下架保留已建订单。秒杀需按 V1 配置开启消费。普通券同步创建待付款订单，同一账号和请求号重试返回原单。详见 [T08 任务记录](docs/归档/T08-商户发券与普通购买.md)。

## T07 登录与门店权限

- 默认关闭演示取码。按上面配置启动后，在登录页点击发送，另开终端从仓库根目录执行 `docker compose exec redis redis-cli GET login:code:13890000990`，号码换成本次使用的虚构演示号码。验证码两分钟内一次有效，重发间隔 60 秒。会话空闲 30 分钟过期，可用 `HMDP_SESSION_MINUTES` 调整。退出只注销当前会话。
- 新建 Compose 空卷会自动执行 [T07 增量 SQL](hm-dianping/src/main/resources/db/t07-migrate.sql)。旧卷需单独核对并应用该脚本，禁止重跑全量初始化。脚本不分配商户权限。已授权的演示账号按实际用户和门店 ID 预绑定到 `tb_shop_merchant(user_id,shop_id)`，未绑定时改店、发券均返回 403。V1 的 T02/T03 迁移要求不变。
- 从后端目录启动时，上传默认落在 `../hmdp-nginx/html/hmdp/imgs/blogs`。如设置 `HMDP_UPLOAD_ROOT`，同时配置 Nginx 的 /imgs/blogs/ 映射。仅允许删除自己未发布的图片。旧图片不自动认领。

## 回归与已知限制

### V3 一键验收与性能复现

无需启动个人开发库。从根目录分别执行以下命令，两个入口都会从独立空卷导入种子数据、T02/T03 和 T07～T12 增量 SQL，绑定回环端口，结束后回收各自资源。T02 预检和迁移通过同一个 MySQL 客户端会话执行。

```powershell
pwsh -NoProfile -File ./regression/Test-Hmdp.ps1 -Benchmark
pwsh -NoProfile -File ./regression/Test-Hmdp.ps1 -Browser
```

两条命令顺序执行，避免争用隔离端口。按 [T14 压测与交付](docs/T14-压测与交付.md) 查看三档缓存、秒杀吞吐、逐单核对及实测边界。浏览器演示可用 `-Serve` 启动独立环境，操作方法见 [回归说明](regression/README.md)。

正常启动后端时，启用 Kafka 订单消费需设置 `HMDP_SECKILL_CONSUME=true`，需要自动恢复时同时设置 `HMDP_RECOVERY_ENABLED=true`。现有开发卷迁移另行安排，新环境可直接使用 Compose 的增量脚本。券列表继续默认 MySQL，可通过启动参数 `--hmdp.cache.voucher-list.mode=redis` 或 `caffeine` 切换。手动演示推荐使用隔离的 `-Serve -Demo`，见 [五分钟交易演示](regression/README.md#五分钟交易演示)。

- 在仓库根目录用 PowerShell 7 运行 `.\regression\Test-Hmdp.ps1`。先按[回归说明](regression/README.md)配置 `-JavaHome` 和 `-MavenWork`。默认路径依赖旧开发机的 JDK 和离线缓存。脚本会创建隔离环境并在退出时清理本轮容器和卷。历史验收记录按任务编号查看。
- 秒杀消费和自动恢复默认关闭，拿到受理单号后仍需核对 MySQL 落库和库存。
- 项目仅供本地开发，勿公开运行日志或直接将演示环境暴露到公网。
