# SSE Push Reliable (MySQL + RabbitMQ demo)

依赖：
- Java 17, Maven
- Docker Compose (用于启动 mysql/redis/rabbitmq)

启动步骤：
1) 启动依赖服务：
   docker compose up -d

2) 构建与运行：
   mvn package
   java -jar target/sse-push-reliable-0.0.1-SNAPSHOT.jar

API:
- GET /sse/connect?userId={userId}           // 建立 SSE 连接
- POST /sse/heartbeat?userId=&connectionId= // 心跳（刷新 TTL）
- POST /sse/ack?messageId=&connectionId=    // 客户端收到消息后调用 ACK

- POST /api/publish                         // 发布消息用于测试
  body JSON:
    {
      "targetType":"TARGETED"|"BROADCAST"|"TOPIC",
      "targetIds":"user1,user2",   // when TARGETED
      "topic":"topic1",            // when TOPIC
      "payload": { "messageId": 123, "text": "hello" }
    }
  返回: { "id": <messageRecordId> }

如何验证：
- 打开浏览器访问 http://localhost:8080/index.html，输入 userId (e.g. alice) 并 Connect。
- 通过 curl 发布消息：
  curl -X POST -H "Content-Type: application/json" -d '{"targetType":"TARGETED","targetIds":"alice","payload":{"messageId":123,"text":"hi alice"}}' http://localhost:8080/api/publish

注意与扩展：
- 生产请增加认证（connect 时校验 token），并对 payload schema 做约束。
- 当用户离线时消息状态为 PENDING_OFFLINE，RetryScheduler 会周期性重试。
- 对于百万级广播或高吞吐场景，请考虑更高效的分发策略（例如按实例分片、使用专门的 pub/sub infra、或直接在边缘缓存分发）。
