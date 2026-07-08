# SS06 - Bai 5: Thuc hanh Thiet ke He thong Huong Su kien va Xu ly Don hang (Creative/Advanced)

## Mo ta y do thiet ke quy trinh 3 buoc

Bai toan: Khi don hang hoan tat, SpeedyCart can thuc hien cac hanh dong phu (gui email, cong diem, thong bao kho) ma khong lam cham API chinh.

Quy trinh 3 buoc duoc thiet ke theo nguyen tac **tu lua chon cong nghe -> phan tich su co -> sinh ma nguon**:

- **Buoc 1 (Options & Trade-offs):** So sanh Kafka vs RabbitMQ de chon message broker phu hop. Day la quyet dinh kien truc quan trong, anh huong den toan bo he thong.
- **Buoc 2 (What-if Scenario):** Gia dinh Email Service sap 3 tieng, phan tich co che dam bao idempotency bang Redis de tranh gui trung email.
- **Buoc 3 (Code Generation with CoT):** Sinh ma nguon Kafka Consumer voi Redis idempotency check va DLQ.

## Noi dung 3 Prompt

### Buoc 1: Prompt tu van va so sanh Broker

```
Ban la mot System Architect chuyen ve Event-Driven Architecture. Toi dang xay dung he thong SpeedyCart: khi don hang hoan tat, can phat OrderCompletedEvent de cac dich vu sau xu ly:
1. Email Service: Gui email xac nhan cho khach
2. Loyalty Service: Cong diem tich luy thanh vien
3. Warehouse Service: Thong bao kho dong goi hang

=== YEU CAU ===
1. De xuat va so sanh 2 giai phap Message Broker: Apache Kafka va RabbitMQ.
2. Lap bang so sanh chi tiet ve:
   - Hieu nang (Throughput, Latency)
   - Kha nang mo rong (Scalability)
   - Do tin cay (Reliability, Durability)
   - Co che phan phoi su kien (Pub/Sub vs Queue)
   - Kha nang luu tru va phat lai su kien (Log-based vs Queue-based)
   - He sinh thai cong cu (Monitoring, Management UI)
3. Voi bai toan cua toi (OrderCompletedEvent, 3 consumers doc lap), hay de xuat broker nao phu hop nhat va giai thich ly do.
```

### Buoc 2: Prompt phan tich kich ban gia dinh (What-if + Idempotency)

```
Tiep tuc bai toan SpeedyCart. Gia dinh:

"Email Service bi sap nguon trong 3 tieng. Trong thoi gian nay, 500 don hang moi duoc tao va OrderCompletedEvent duoc publish len Kafka. Khi Email Service hoat dong tro lai, no se tieu thu 500 event ton dong."

=== VAN DE ===
1. Tin nhan tren Broker co bi mat khong trong thoi gian Email Service sap? (Giai thich co che Kafka retention + offset commit)
2. Khi Email Service chay lai, lam the nao de dam bao moi don hang chi gui DUNG 1 email (khong gui trung)?
3. De xuat giai phap su dung Redis lam Idempotency Key Store:
   - Cau truc key nhu the nao?
   - TTL bao nhieu la phu hop?
   - Khi nao can kiem tra Redis (truoc khi gui email hay sau khi gui email thanh cong)?
   - Neu Redis bi sap, co che fallback?

=== YEU CAU ===
Phan tich chi tiet va de xuat giai phap toi uu.
```

### Buoc 3: Prompt sinh ma nguon CoT

```
Bay gio hay dong vai tro la Senior Java Developer chuyen ve Kafka, Redis va Spring Boot.

Toi can implement Kafka Consumer cho OrderCompletedEvent cua SpeedyCart.

=== CHAIN-OF-THOUGHT: Suy luan tung buoc TRUOC KHI VIET CODE ===
Buoc 1: Phan tich luong xu ly:
   a) Nhan event tu Kafka
   b) Kiem tra idempotency trong Redis (eventId da xu ly chua?)
   c) Neu chua: gui email, cap nhat Redis, commit offset
   d) Neu roi: skip, commit offset

Buoc 2: Xu ly ngoai le:
   - Neu loi Redis: cho phep tiep tuc (fail-open) de khong lam tre xu ly
   - Neu loi Mail Server: retry 3 lan, sau do gui vao Dead Letter Topic (DLQ)
   - Neu loi khac: ghi log ERROR, gui vao DLQ

Buoc 3: Thiet ke cac thanh phan code:
   - OrderCompletedEvent (DTO)
   - OrderEventListener (@KafkaListener)
   - EmailServiceClient (goi Mail Server)
   - IdempotencyService (kiem tra Redis)
   - DeadLetterService (gui event loi sang DLQ)

=== RANG BUOC ===
- Su dung Spring Kafka, @KafkaListener
- Su dung RedisTemplate de kiem tra idempotency
- @Slf4j cho logging
- Cau hinh retry + DLQ trong application.yml

SAU KHI PHAN TICH XONG, hay sinh ma nguon Java hoan chinh.
```

## Minh chung thuc te: Log chat ca 3 luot

---

### BUOC 1: SO SANH KAFKA vs RABBITMQ

---

**AI:**

## Bang so sanh Kafka vs RabbitMQ

| Tieu chi | Apache Kafka | RabbitMQ |
|---|---|---|
| **Kieu kien truc** | Log-based, distributed commit log | Queue-based, message broker truyen thong |
| **Co che luu tru** | Disk (append-only log), co the luu lau dai | Disk hoac RAM (theo cau hinh), tu dong xoa sau khi consumed |
| **Throughput** | Rat cao (hàng trieu msg/s) | Cao (vài tram ngan msg/s) |
| **Latency** | Thap (p99 < 10ms) | Rat thap (p99 < 1ms) |
| **Scalability** | Rat tot (partition cho phep scale ngang) | Trung binh (can clustering + mirrored queues) |
| **Message ordering** | Dam bao trong 1 partition | Dam bao trong 1 queue |
| **Pub/Sub** | Consumer group: moi group nhan ban copy cua message | Exchange + Binding: moi queue nhan ban copy |
| **Replay message** | Duoc (reset consumer offset) | Khong (message bi xoa sau khi ack) |
| **Durability** | Replication factor, ISR (In-Sync Replicas) | Mirrored queues, Publisher Confirms |
| **Monitoring** | Kafka Manager, Confluent Control Center, Burrow | RabbitMQ Management UI (built-in) |
| **Ngon ngu ho tro** | Java (Kafka Client), Confluent Schema Registry | Java (AMQP), nhieu thu vien ngon ngu |
| **He sinh thai** | Kafka Streams, Kafka Connect, KSQL | MQTT, STOMP, AMQP plugins |

### Phan tich cho SpeedyCart

Voi bai toan:
- 3 consumers doc lap (Email, Loyalty, Warehouse)
- Moi consumer can nhan **tat ca** OrderCompletedEvent (Pub/Sub model)
- Can kha nang replay neu consumer gap loi (reset offset)
- Scale tot khi luong don hang tang

**De xuat: Apache Kafka**

Ly do:
1. **Pub/Sub tu nhien:** Kafka consumer group cho phep moi dich vu (Email, Loyalty, Warehouse) la mot group rieng, moi group nhan ban copy day du cua event.
2. **Log-based retention:** Event duoc giu lai tren disk (cau hinh retention), neu Email Service gap loi va sap 3 tieng, no co the bat lai tu offset cu ma khong mat event nao.
3. **Scalability:** Khi luong don hang tang, chi can tang so partition.
4. **Replay:** Co the reset consumer offset de phat lai event (chua can thiet nhung tot cho debugging).
5. **He sinh thai:** Kafka Streams, Kafka Connect cho phep mo rong sau nay.

---

### BUOC 2: PHAN TICH WHAT-IF + IDEMPOTENCY

---

**AI:**

## 1. Tin nhan co bi mat khi Email Service sap 3 tieng khong?

**KHONG.** Voi Kafka, message khong bi mat khi consumer sap vi:

- **Retention policy:** Kafka giu message tren disk trong thoi gian cau hinh (mac dinh 7 ngay hoac 1GB). Du consumer offline 3 tieng, message van con.
- **Offset commit:** Consumer tu commit offset (vi tri da doc) vao Kafka topic `__consumer_offsets`. Khi consumer chay lai, no doc offset cu va tiep tuc tu do.
- **Khong xoa message sau consume:** Khac voi RabbitMQ (xoa sau ack), Kafka ghi log append-only. Consumer chi danh dau offset da doc.

**Tuy nhien can luu y:**
- Cau hinh `retention.ms` va `retention.bytes` phai du lon (> 3 tieng)
- Cau hinh `min.insync.replicas` de dam bo message duoc replication

## 2. Giai phap Idempotency voi Redis

### Tai sao can Idempotency?

Khi Email Service chay lai sau 3 tieng, no se doc lai **tat ca** event chua duoc commit offset -> co the gui trung email. Tham chi voi auto-commit, co the gui trung do duplicate trong qua trinh reprocessing.

### Giai phap: Redis Idempotency Key Store

**Cau truc key:**
```
idempotency:email:order:{orderId} -> { "processedAt": "2024-06-20T10:30:00Z", "emailSent": true }
TTL: 7 ngay (bang retention cua Kafka)
```

**Luong xu ly:**
```
1. Nhan OrderCompletedEvent (co eventId = orderId)
2. SETNX idempotency:email:order:{orderId} "processing" (NX = chi set neu key chua ton tai)
   => Neu 0 (key da ton tai): SKIP (da xu ly roi)
   => Neu 1 (key moi): tiep tuc buoc 3
3. Gui email qua Mail Server
4. Gui thanh cong: SET idempotency:email:order:{orderId} "done" EX 604800
5. Gui that bai: DELETE key (de retry sau)

-> Neu Redis bi SAP: Khong kiem tra duoc, cho phep gui (fail-open). 
   Truong hop xau nhat: gui trung 1 email. Chap nhan duoc trong thuc te.
```

### Khi nao kiem tra Redis?

**Kiem tra TRUOC khi gui email.** Neu kiem tra sau khi gui, co the gui trung khi mail server response cham hoac timeout.

**Neu Redis bi sap:**
- Khong kiem tra duoc idempotency
- Fallback: cho phep gui (gui them email khong gay hai bang mat email)
- Ghi log ERROR de team infra biet

---

### BUOC 3: MA NGUON JAVA KAFKA CONSUMER HOAN CHINH

---

**AI:**

## Phan tich CoT

**Buoc 1:** Luong xu ly:
1. Nhan event tu topic `order.completed`
2. Kiem tra Redis: `SETNX idempotency:email:{orderId} "processing"`
3. Neu key moi: gui email -> update Redis -> commit offset
4. Neu key cu: skip -> commit offset

**Buoc 2:** Xu ly loi:
- Redis loi -> fail-open (cho gui)
- Mail Server loi -> retry 3 lan -> neu het retry -> gui vao DLQ
- Loi khac -> log + DLQ

**Buoc 3:** Code components:
- `OrderCompletedEvent` - DTO
- `IdempotencyService` - Redis check
- `EmailServiceClient` - WebClient goi Mail Server
- `OrderEventListener` - @KafkaListener chinh
- DLQ config trong application.yml

### application.yml

```yaml
spring:
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
    consumer:
      group-id: email-service
      auto-offset-reset: earliest
      enable-auto-commit: false  # Manual commit de kiem soat offset
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: "com.speedycart.event"
        spring.json.value.default.type: "com.speedycart.event.OrderCompletedEvent"
    listener:
      ack-mode: manual
      concurrency: 3

  data:
    redis:
      host: ${REDIS_HOST:localhost}
      port: ${REDIS_PORT:6379}

speedycart:
  kafka:
    topic:
      order-completed: order.completed
      dlq: order.completed.dlq
    retry:
      max-attempts: 3
      initial-backoff: 1000
      multiplier: 2.0
```

### OrderCompletedEvent.java

```java
package com.speedycart.event;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderCompletedEvent {
    private String eventId;
    private String orderId;
    private String customerId;
    private String customerEmail;
    private String customerName;
    private BigDecimal totalAmount;
    private Instant completedAt;
}
```

### IdempotencyService.java

```java
package com.speedycart.email.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
public class IdempotencyService {

    private final RedisTemplate<String, String> redisTemplate;

    private static final String KEY_PREFIX = "idempotency:email:";
    private static final Duration TTL = Duration.ofDays(7);

    public IdempotencyService(RedisTemplate<String, String> redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    /**
     * Kiem tra xem event da duoc xu ly chua.
     *
     * @param orderId ID cua don hang
     * @return true neu DA xu ly roi, false neu chua
     */
    public boolean isAlreadyProcessed(String orderId) {
        try {
            String key = KEY_PREFIX + orderId;
            String value = redisTemplate.opsForValue().get(key);
            if ("done".equals(value)) {
                log.debug("Idempotency check: order {} already processed", orderId);
                return true;
            }
            return false;

        } catch (RedisConnectionFailureException e) {
            log.error("Redis connection failed during idempotency check for order {}. " +
                    "Falling back to allow processing (fail-open).", orderId, e);
            return false; // Fail-open: cho phep xu ly de khong mat email
        } catch (DataAccessException e) {
            log.error("Redis error during idempotency check for order {}", orderId, e);
            return false;
        }
    }

    /**
     * Danh dau event da duoc xu ly trong Redis.
     */
    public void markAsProcessed(String orderId) {
        try {
            String key = KEY_PREFIX + orderId;
            redisTemplate.opsForValue().set(key, "done", TTL.toSeconds(), TimeUnit.SECONDS);
            log.debug("Idempotency mark: order {} marked as processed", orderId);
        } catch (Exception e) {
            log.error("Failed to mark order {} as processed in Redis: {}", orderId, e.getMessage());
            // Khong throw exception: viec danh dau that bai khong duoc lam hong luong xu ly
        }
    }
}
```

### EmailServiceClient.java

```java
package com.speedycart.email.service;

import com.speedycart.event.OrderCompletedEvent;
import io.netty.channel.ChannelOption;
import io.netty.handler.timeout.ReadTimeoutHandler;
import io.netty.handler.timeout.WriteTimeoutHandler;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
public class EmailServiceClient {

    private final WebClient webClient;

    @Value("${speedycart.kafka.retry.max-attempts:3}")
    private int maxRetries;

    public EmailServiceClient(@Value("${mail.api.url:https://api.mailgun.net/v3}") String mailApiUrl) {
        HttpClient httpClient = HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 5000)
                .doOnConnected(conn -> conn
                        .addHandlerLast(new ReadTimeoutHandler(10000, TimeUnit.MILLISECONDS))
                        .addHandlerLast(new WriteTimeoutHandler(10000, TimeUnit.MILLISECONDS)));

        this.webClient = WebClient.builder()
                .baseUrl(mailApiUrl)
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .defaultHeader(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .build();
    }

    /**
     * Gui email xac nhan don hang. Co retry 3 lan.
     */
    public void sendConfirmationEmail(OrderCompletedEvent event) {
        Map<String, Object> emailPayload = Map.of(
                "to", event.getCustomerEmail(),
                "subject", "Order Confirmation - " + event.getOrderId(),
                "body", String.format(
                        "Dear %s, your order %s has been confirmed. Total: %s VND. Thank you!",
                        event.getCustomerName(), event.getOrderId(), event.getTotalAmount())
        );

        try {
            webClient.post()
                    .uri("/send")
                    .bodyValue(emailPayload)
                    .retrieve()
                    .bodyToMono(Void.class)
                    .retryWhen(Retry.backoff(maxRetries, Duration.ofSeconds(1))
                            .maxBackoff(Duration.ofSeconds(5))
                            .doBeforeRetry(retrySignal ->
                                    log.warn("Email send retry {}/{} for order {}",
                                            retrySignal.totalRetries() + 1, maxRetries, event.getOrderId()))
                            .onRetryExhaustedThrow((spec, signal) -> {
                                log.error("All {} email send retries exhausted for order {}",
                                        maxRetries, event.getOrderId());
                                return new EmailSendException("Failed to send email after "
                                        + maxRetries + " retries for order " + event.getOrderId(),
                                        signal.failure());
                            }))
                    .block(); // Block la can thiet trong Kafka consumer thread

            log.info("Email sent successfully for order: {}", event.getOrderId());

        } catch (Exception e) {
            log.error("Failed to send confirmation email for order {}: {}",
                    event.getOrderId(), e.getMessage());
            throw new EmailSendException("Failed to send email for order "
                    + event.getOrderId(), e);
        }
    }
}
```

### EmailSendException.java

```java
package com.speedycart.email.exception;

public class EmailSendException extends RuntimeException {
    public EmailSendException(String message) { super(message); }
    public EmailSendException(String message, Throwable cause) { super(message, cause); }
}
```

### OrderEventListener.java (Kafka Consumer)

```java
package com.speedycart.email.listener;

import com.speedycart.email.exception.EmailSendException;
import com.speedycart.email.service.EmailServiceClient;
import com.speedycart.email.service.IdempotencyService;
import com.speedycart.event.OrderCompletedEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class OrderEventListener {

    private final IdempotencyService idempotencyService;
    private final EmailServiceClient emailServiceClient;
    private final KafkaTemplate<String, OrderCompletedEvent> kafkaTemplate;

    @Value("${speedycart.kafka.topic.dlq:order.completed.dlq}")
    private String dlqTopic;

    public OrderEventListener(IdempotencyService idempotencyService,
                              EmailServiceClient emailServiceClient,
                              @Qualifier("kafkaTemplate") KafkaTemplate<String, OrderCompletedEvent> kafkaTemplate) {
        this.idempotencyService = idempotencyService;
        this.emailServiceClient = emailServiceClient;
        this.kafkaTemplate = kafkaTemplate;
    }

    @KafkaListener(
            topics = "${speedycart.kafka.topic.order-completed}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleOrderCompletedEvent(
            ConsumerRecord<String, OrderCompletedEvent> record,
            Acknowledgment acknowledgment) {

        OrderCompletedEvent event = record.value();
        log.info("=== Received OrderCompletedEvent: eventId={}, orderId={}, customer={}",
                event.getEventId(), event.getOrderId(), event.getCustomerEmail());

        try {
            // Buoc 1: Kiem tra idempotency
            if (idempotencyService.isAlreadyProcessed(event.getOrderId())) {
                log.info("Order {} already processed. Skipping.", event.getOrderId());
                acknowledgment.acknowledge();
                return;
            }

            // Buoc 2: Gui email
            log.info("Sending confirmation email for order: {}", event.getOrderId());
            emailServiceClient.sendConfirmationEmail(event);

            // Buoc 3: Danh dau da xu ly trong Redis
            idempotencyService.markAsProcessed(event.getOrderId());

            // Buoc 4: Acknowledge (commit offset)
            acknowledgment.acknowledge();
            log.info("Order {} processed successfully. Email sent to: {}",
                    event.getOrderId(), event.getCustomerEmail());

        } catch (EmailSendException e) {
            // Het retry van that bai -> gui vao DLQ
            log.error("Failed to send email for order {} after retries. Sending to DLQ.",
                    event.getOrderId());
            sendToDeadLetterQueue(event, e);
            acknowledgment.acknowledge(); // Ack de khong xu ly lai

        } catch (Exception e) {
            log.error("Unexpected error processing order {}: {}",
                    event.getOrderId(), e.getMessage(), e);
            sendToDeadLetterQueue(event, e);
            acknowledgment.acknowledge();
        }
    }

    /**
     * Gui event loi sang Dead Letter Queue de xu ly sau.
     */
    private void sendToDeadLetterQueue(OrderCompletedEvent event, Throwable cause) {
        try {
            // Them thong tin loi vao header
            var record = new org.springframework.kafka.support.SendResult<>(
                    kafkaTemplate.send(dlqTopic, event.getOrderId(), event), null);
            log.warn("Event sent to DLQ: eventId={}, orderId={}, reason={}",
                    event.getEventId(), event.getOrderId(), cause.getMessage());
        } catch (Exception e) {
            log.error("Failed to send event to DLQ for order {}: {}",
                    event.getOrderId(), e.getMessage());
        }
    }
}
```

### KafkaConfig.java

```java
package com.speedycart.email.config;

import com.speedycart.event.OrderCompletedEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    @Value("${spring.kafka.consumer.auto-offset-reset}")
    private String autoOffsetReset;

    @Value("${spring.kafka.listener.concurrency:3}")
    private int concurrency;

    @Bean
    public ConsumerFactory<String, OrderCompletedEvent> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, autoOffsetReset);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.speedycart.event");
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, OrderCompletedEvent.class.getName());
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderCompletedEvent>
    kafkaListenerContainerFactory(ConsumerFactory<String, OrderCompletedEvent> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, OrderCompletedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(concurrency);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }

    @Bean
    public ProducerFactory<String, OrderCompletedEvent> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, OrderCompletedEvent> kafkaTemplate(
            ProducerFactory<String, OrderCompletedEvent> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }
}
```
