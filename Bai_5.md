# BÀI 5: Thực hành Thiết kế Hệ thống Hướng Sự kiện và Xử lý Đơn hàng (Creative/Advanced)

## 1. Mô tả ý đồ thiết kế quy trình 3 bước

Quy trình tương tác 3 bước liên tiếp được thiết kế dựa trên tư duy **Đi từ vĩ mô đến vi mô (Top-Down Engineering)** nhằm giải quyết một cách toàn diện bài toán kiến trúc hướng sự kiện cho SpeedyCart:

*   **Bước 1: Tư vấn và lựa chọn Broker (Kiến trúc vĩ mô - Architectural Decision):**
    Trước khi viết code, chúng ta phải quyết định nền tảng cơ sở hạ tầng. Việc so sánh Apache Kafka và RabbitMQ giúp hiểu rõ triết lý của từng công cụ. Lập bảng so sánh định lượng là bước đi thiết yếu để chọn lựa giải pháp phù hợp với tốc độ tăng trưởng của SpeedyCart, tránh việc chọn sai công nghệ dẫn đến việc đập đi làm lại sau này.
*   **Bước 2: Phân tích kịch bản sập hệ thống (Thiết kế chống chịu lỗi - Resilience & Idempotency):**
    Hệ thống phân tán luôn có rủi ro sập đổ (Design for Failure). Bước này đi sâu vào việc giải quyết bài toán thực tế: khi Email Service bị sập nguồn trong 3 tiếng, tin nhắn sẽ tích tụ ở đâu? Khi service sống lại, làm sao để hệ thống không bị "nghẽn" hoặc gửi trùng hàng nghìn email cho khách (gây spam phiền toái). Việc thiết kế cơ chế Idempotency bằng Redis Key-Store tại bước này làm nền tảng nghiệp vụ chặt chẽ trước khi hiện thực hóa bằng mã nguồn.
*   **Bước 3: Thiết kế Prompt sinh mã nguồn CoT (Hiện thực hóa mã nguồn - Implementation & Recovery):**
    Từ bản thiết kế kiến trúc ở Bước 1 và giải pháp nghiệp vụ chống trùng ở Bước 2, chúng ta yêu cầu AI sinh mã nguồn Spring Boot hoàn chỉnh. Bằng cách áp dụng CoT (suy nghĩ từng bước) cùng các ràng buộc thực tiễn (DLQ, Retry, Redis Template, @Slf4j), chúng ta đảm bảo AI viết ra một đoạn code chạy được, có xử lý ngoại lệ nghiêm ngặt, sẵn sàng tích hợp vào dự án thật.

---

## 2. Nội dung của 3 Prompt tương ứng với các bước

### Prompt 1: Tư vấn và lựa chọn Broker (Lượt 1)
```text
Bạn là một System Architect cấp cao. Hãy tư vấn giải pháp phân phối sự kiện đơn hàng hoàn tất (OrderCompletedEvent) cho hệ thống SpeedyCart.
Nhiệm vụ:
1. Đề xuất và so sánh chi tiết hai giải pháp: Apache Kafka và RabbitMQ để phân phối sự kiện đến các dịch vụ tiêu thụ (Email Service, Loyalty Service, Warehouse Service).
2. Lập một bảng so sánh trực quan giữa Apache Kafka và RabbitMQ dựa trên các tiêu chí: Hiệu năng (Throughput & Latency), Khả năng mở rộng (Scalability), Độ tin cậy/Bền vững dữ liệu (Durability), Cơ chế phân phối tin nhắn (Pull vs Push), và Độ phức tạp vận hành.
3. Đưa ra khuyến nghị cuối cùng cho hệ thống SpeedyCart (tần suất đặt đơn cao, cần mở rộng trong tương lai).
Trình bày rõ ràng bằng Markdown.
```

### Prompt 2: Phân tích kịch bản sập hệ thống & Idempotency (Lượt 2)
```text
Chúng ta thống nhất lựa chọn Apache Kafka làm Broker. Bây giờ, hãy đóng vai trò là Chuyên gia Bảo mật & Chống chịu lỗi Hệ thống để giải quyết sự cố sau:
Kịch bản giả định: "Dịch vụ gửi Email (Email Service) bị sập nguồn hoàn toàn trong vòng 3 tiếng liên tục."
Hãy phân tích và trả lời:
1. Trong thời gian 3 tiếng đó, các tin nhắn 'OrderCompletedEvent' gửi từ Order Service lên Kafka Broker có bị mất không? Giải thích cơ chế lưu trữ của Kafka giúp bảo toàn dữ liệu này.
2. Khi Email Service hoạt động trở lại, nó sẽ nhận một lượng lớn tin nhắn dồn ứ. Làm thế nào để đảm bảo hệ thống chỉ gửi đúng 1 email cho mỗi đơn hàng (chống trùng lặp - Idempotency)?
3. Hãy đề xuất giải pháp chi tiết sử dụng Redis làm Idempotency Key Store. Quy trình kiểm tra, ghi nhận trạng thái event (PROCESSING, COMPLETED) trong Redis diễn ra như thế nào?
```

### Prompt 3: Thiết kế Prompt sinh mã nguồn CoT (Lượt 3)
```text
Bạn là một Senior Java Developer. Hãy áp dụng cấu trúc Chain-of-Thought (suy nghĩ từng bước) để thiết kế và viết mã nguồn Java Spring Boot cho một Kafka Consumer (OrderEventListener).
Ràng buộc và yêu cầu kỹ thuật:
1. Sử dụng annotation `@KafkaListener` để lắng nghe topic "order-completed-topic".
2. Tích hợp với `StringRedisTemplate` để thực hiện kiểm tra tính Idempotent của event dựa trên `eventId` đi kèm trong message. Sử dụng lệnh nguyên tử `setIfAbsent` (tương đương SETNX) với thời gian hết hạn (TTL) là 24 giờ.
3. Nếu Event đã được xử lý (trùng lặp), ghi log cảnh báo và bỏ qua (acknowledge). Nếu chưa xử lý, tiến hành gọi dịch vụ `EmailService.sendEmail()`.
4. Nếu gặp lỗi kết nối với Mail Server khi gửi mail, hãy thực hiện cơ chế tự động gửi lại (Retry) tối đa 3 lần. Nếu vẫn thất bại sau 3 lần, hệ thống phải tự động chuyển tin nhắn này sang Dead Letter Queue (DLQ) để xử lý thủ công sau, tránh làm nghẽn luồng tiêu thụ.
5. Sử dụng `@Slf4j` để ghi log chi tiết mọi bước xử lý.
Hãy viết code sạch, chuẩn Enterprise, có giải thích logic từng bước bằng comment.
```

---

## 3. Minh chứng thực tế (Text log phản hồi của cả 3 lượt chat)

***

### [LƯỢT CHAT 1] PHẢN HỒI CỦA AI:

Chào bạn, dưới vai trò Kiến trúc sư Hệ thống, tôi xin đưa ra bảng phân tích và so sánh giữa Apache Kafka và RabbitMQ cho bài toán phân phối sự kiện `OrderCompletedEvent` của SpeedyCart.

#### Bảng so sánh giữa Apache Kafka và RabbitMQ

| Tiêu chí so sánh | Apache Kafka | RabbitMQ |
| :--- | :--- | :--- |
| **Mô hình phân phối** | **Pull-based:** Consumer chủ động kéo dữ liệu từ broker khi sẵn sàng. | **Push-based:** Broker chủ động đẩy dữ liệu đến consumer khi có tin nhắn mới. |
| **Hiệu năng (Throughput)** | **Cực kỳ cao (Triệu msg/sec):** Thiết kế ghi tuần tự xuống đĩa cứng (Commit Log) tận dụng tối đa I/O đĩa. | **Trung bình - Cao (Chục nghìn msg/sec):** Bị giới hạn do cơ chế quản lý queue phức tạp trong RAM. |
| **Khả năng mở rộng** | **Dễ dàng mở rộng ngang:** Nhờ cơ chế chia nhỏ topic thành các Partitions phân tán trên nhiều Cluster Nodes. | **Khó mở rộng ngang hơn:** Phải thiết lập Clustering phức tạp, giới hạn bởi hiệu năng ghi đồng bộ queue. |
| **Bền vững dữ liệu** | **Mặc định bền vững:** Tin nhắn được lưu trên đĩa cứng và có thể lưu giữ lâu dài (Retention Policy). | **Có thể cấu hình:** Mặc định tin nhắn bị xóa sau khi tiêu thụ. Cần bật chế độ Durable Queue để lưu đĩa. |
| **Phù hợp nghiệp vụ** | Event Sourcing, Phân tích log luồng dữ liệu thời gian thực, Hệ thống Pub/Sub quy mô lớn. | Định tuyến tin nhắn phức tạp (Routing key, Wildcard), Yêu cầu phân phối tin nhắn nhanh chóng, tin cậy. |

#### Khuyến nghị cho SpeedyCart:
Tôi đề xuất lựa chọn **Apache Kafka**. 
*Lý do:* Sự kiện `OrderCompletedEvent` có tính chất quan trọng và cần được tiêu thụ bởi nhiều dịch vụ độc lập (Email, Loyalty, Warehouse). Kafka hỗ trợ mô hình **Consumer Group** rất mạnh mẽ, cho phép mỗi dịch vụ tự quản lý con trỏ đọc (offset) của mình độc lập mà không ảnh hưởng đến nhau. Ngoài ra, khả năng mở rộng ngang của Kafka giúp SpeedyCart dễ dàng gánh được lượng truy cập cực lớn trong các mùa lễ hội (Mega Sale) mà không lo sập Broker.

---

### [LƯỢT CHAT 2] PHẢN HỒI CỦA AI:

Chào bạn, tôi xin giải quyết kịch bản sự cố sập nguồn Email Service trong 3 tiếng và thiết kế giải pháp chống trùng lặp (Idempotency) sử dụng Redis.

#### 1. Dữ liệu tin nhắn có bị mất trong 3 tiếng Email Service sập không?
**Câu trả lời là KHÔNG BỊ MẤT.**
*Cơ chế hoạt động của Kafka:*
Khi Email Service bị sập, các sự kiện `OrderCompletedEvent` vẫn được gửi từ Order Service lên Kafka Broker bình thường. Kafka không đẩy tin nhắn đi mà lưu trực tiếp các sự kiện này vào Commit Log trên đĩa cứng của các Kafka Brokers. 
Thời gian lưu trữ mặc định của Kafka (Retention Period) thường là **7 ngày** (`log.retention.hours=168`). Do đó, việc Email Service ngoại tuyến 3 tiếng không gây mất mát dữ liệu. Offset (vị trí đọc) của Email Service consumer group trên Kafka partition vẫn được giữ nguyên tại thời điểm trước khi sập.

#### 2. Thiết kế cơ chế chống trùng lặp (Idempotency) khi phục hồi hoạt động
Khi Email Service sống lại, nó sẽ đọc dồn dập (polling) các tin nhắn chưa xử lý từ Kafka. Do cơ chế gửi tin nhắn của Kafka đảm bảo phân phối ít nhất một lần (At-least-once Delivery), kết hợp với việc mạng chập chờn có thể gây ra hiện tượng gửi trùng một event nhiều lần. Để chống trùng lặp gửi email, chúng ta áp dụng mẫu thiết kế **Idempotency Consumer**.

Quy trình sử dụng Redis làm **Idempotency Key Store** diễn ra như sau:

```mermaid
sequenceDiagram
    participant K as Kafka Broker
    participant C as Email Consumer
    participant R as Redis Store
    participant M as Mail Server

    K->>C: Nhận OrderCompletedEvent (eventId, orderId)
    C->>R: SETNX (key="event:email:" + eventId, value="PROCESSING", EX=86400)
    alt Key đã tồn tại (SETNX trả về false)
        R-->>C: Đã có key
        C->>K: Acknowledge (Bỏ qua tin nhắn trùng)
    else Key chưa tồn tại (SETNX trả về true)
        R-->>C: Lưu thành công (Chấp nhận xử lý)
        C->>M: Gọi API gửi Email xác nhận
        alt Gửi Email thành công
            C->>R: SET (key="event:email:" + eventId, value="COMPLETED")
            C->>K: Acknowledge (Xong)
        else Gửi Email thất bại
            C->>R: DEL (key="event:email:" + eventId)
            C->>C: Kích hoạt Retry / Quăng lỗi chuyển DLQ
        end
    end
```

---

### [LƯỢT CHAT 3] PHẢN HỒI CỦA AI:

Chào bạn, đây là phần triển khai mã nguồn Java Spring Boot cho Kafka Consumer sử dụng cấu trúc tư duy Chain-of-Thought (CoT).

#### Bước 1: Tư duy phân rã các bước xử lý của Consumer
1.  **Nhận thông điệp:** Lắng nghe JSON string từ topic của Kafka, deserialize sang đối tượng Java `OrderCompletedEvent`.
2.  **Đảm bảo tính duy nhất (Idempotency):** Tạo key duy nhất dựa trên `eventId` của event. Thực hiện lệnh `SETNX` với Redis. Nếu key đã tồn tại, dừng xử lý ngay lập tức để tránh trùng lặp.
3.  **Xử lý nghiệp vụ chính:** Thực hiện gửi email thông qua `EmailService`.
4.  **Xử lý lỗi và cơ chế gửi lại (Retry & DLQ):** Bao bọc quá trình gửi email trong khối try-catch. Cấu hình cơ chế Spring Kafka Error Handling để tự động retry và đẩy sang Dead Letter Topic (DLT) sau khi vượt quá số lần cấu hình.

#### Bước 2: Viết mã nguồn cấu hình Spring Kafka (Retry & DLT Configuration)
Cấu hình này định nghĩa trình quản lý lỗi (ErrorHandler) để tự động gửi tin nhắn lỗi sang topic DLT sau 3 lần thử lại thất bại.

```java
package com.speedycart.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Slf4j
@Configuration
public class KafkaConsumerConfig {

    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<Object, Object> template) {
        // Cấu hình gửi sang DLQ (mặc định tên topic gốc + ".DLT") khi thất bại
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template);

        // Thử lại 3 lần, mỗi lần cách nhau 2 giây
        FixedBackOff backOff = new FixedBackOff(2000L, 3);

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        
        // Log cảnh báo khi chuyển sang DLQ
        handler.setCommitRecovered(true);
        log.info("Khởi tạo DefaultErrorHandler thành công với 3 lần Retry và cơ chế DLQ.");
        return handler;
    }
}
```

#### Bước 3: Viết mã nguồn Kafka Consumer `OrderEventListener`

```java
package com.speedycart.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.speedycart.event.OrderCompletedEvent;
import com.speedycart.service.EmailService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventListener {

    private final StringRedisTemplate redisTemplate;
    private final EmailService emailService;
    private final ObjectMapper objectMapper;

    private static final String IDEMPOTENCY_KEY_PREFIX = "event:email:idempotency:";
    private static final Duration KEY_TTL = Duration.ofHours(24); // TTL 24 tiếng để dọn rác tự động

    @KafkaListener(
            topics = "order-completed-topic",
            groupId = "email-service-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleOrderCompletedEvent(String messageJson) {
        OrderCompletedEvent event;
        try {
            // 1. Phân giải tin nhắn JSON sang Object
            event = objectMapper.readValue(messageJson, OrderCompletedEvent.class);
            log.info("Nhận được sự kiện OrderCompletedEvent. Event ID: {}, Order ID: {}", 
                    event.getEventId(), event.getOrderId());
        } catch (Exception e) {
            log.error("Không thể phân giải tin nhắn JSON: {}. Lỗi: {}", messageJson, e.getMessage());
            // Trả lỗi để Kafka biết và bỏ qua tin nhắn hỏng này (hoặc đẩy đi chỗ khác)
            return;
        }

        String redisKey = IDEMPOTENCY_KEY_PREFIX + event.getEventId();

        // 2. Thực hiện cơ chế kiểm tra trùng lặp nguyên tử (SETNX)
        // setIfAbsent sẽ trả về true nếu key chưa tồn tại, ngược lại trả về false
        Boolean isUnique = redisTemplate.opsForValue().setIfAbsent(redisKey, "PROCESSING", KEY_TTL);

        if (Boolean.FALSE.equals(isUnique)) {
            log.warn("Phát hiện sự kiện trùng lặp. Event ID: {} đã được xử lý hoặc đang xử lý. Bỏ qua.", 
                    event.getEventId());
            return; // Dừng xử lý để tránh spam gửi mail
        }

        try {
            log.info("Bắt đầu thực hiện gửi email cho đơn hàng: {} của Khách hàng: {}", 
                    event.getOrderId(), event.getCustomerEmail());
            
            // 3. Thực hiện nghiệp vụ gửi Email
            emailService.sendOrderEmail(event.getCustomerEmail(), event.getOrderId());
            
            // 4. Gửi email thành công, cập nhật trạng thái trong Redis sang COMPLETED
            redisTemplate.opsForValue().set(redisKey, "COMPLETED", KEY_TTL);
            log.info("Đã gửi email thành công và cập nhật trạng thái hoàn thành cho Event ID: {}", 
                    event.getEventId());
            
        } catch (Exception e) {
            log.error("Lỗi khi gửi email cho Event ID: {}. Lý do: {}", event.getEventId(), e.getMessage());
            
            // 5. Gửi lỗi, xóa key trong Redis để cho phép thử lại (Retry)
            redisTemplate.delete(redisKey);
            log.info("Đã xóa Idempotency Key trong Redis để sẵn sàng cho lần thử lại tiếp theo.");
            
            // Ném ngoại lệ ra để kích hoạt cơ chế Retry & DLQ của Spring Kafka
            throw new RuntimeException("Gửi email thất bại, yêu cầu Kafka thử lại.", e);
        }
    }
}
```

#### Bước 4: Khai báo Event Model `OrderCompletedEvent.java`
```java
package com.speedycart.event;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderCompletedEvent {
    private String eventId;     // UUID duy nhất cho từng sự kiện sinh ra
    private String orderId;     // ID của đơn hàng
    private String customerEmail;
    private Long timestamp;
}
```

***
*(Kết thúc phản hồi từ AI)*
