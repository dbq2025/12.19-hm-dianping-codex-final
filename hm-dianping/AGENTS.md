# 黑马点评后端协作约定

- 本目录是主要后端。学习、源码分析和面试准备按 [项目根目录约定](../AGENTS.md) 执行，以当前工作区的实际源码和配置为依据。
- 开发用 JDK 8。需要编译和启动时，从本目录运行 `mvn -DskipTests compile` 和 `mvn spring-boot:run`，复用现有 Maven 设置及依赖缓存。运行前核对 [Compose 配置](../compose.yaml) 对应的依赖和端口。初始化 SQL 位于 `src/main/resources/db/hmdp.sql`。
- 根据实际报错做最小修复。新增业务、改架构或扩大数据操作前先明确需求与授权。保留已有修改和暂存区，按改动范围验证并说明结果。
- `.cursor` 的 Redis Stream 流程是历史参考。讲解秒杀时重新核对 Lua、生产者、消费者和落库调用点，以当前源码与运行证据判断链路状态。
- Compose 在本机映射 MySQL 3307、Redis 6379、Kafka 9092。后端监听 8081。先按[根目录说明](../README.md)核对数据源环境变量，避免误连默认 3306。不要对已有业务库手工执行含删表语句的初始化 SQL。
- 获准运行回归时，从仓库根目录使用 PowerShell 7 执行 `./regression/Test-Hmdp.ps1`。先核对 JDK、Maven 缓存和隔离端口，脚本退出时会清理本轮测试容器及卷。不要将回归工具连接到开发库。
- 核实秒杀结果时分别检查 Lua 返回值、Redis 库存与资格、Kafka 消息格式和监听状态、MySQL 订单及库存。接口返回订单号不能证明事务已提交。
