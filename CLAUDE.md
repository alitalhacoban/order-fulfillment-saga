# CLAUDE.md — order-fulfillment-saga

Bu dosya, Claude Code'un bu repoda nasıl çalışacağını tanımlar. Her oturumun başında okunmalı ve kurallarına uyulmalıdır.

---

## 1. Proje Özeti

Kullanıcının sipariş oluşturduğu, stokların rezerve edildiği, ödemenin alındığı ve kargo sürecinin başlatıldığı, **microservice** mimarisinde bir sipariş karşılama (order fulfillment) sistemi.

Projenin öğrenme ve portföy hedefleri:
- **Saga Orchestration** ile dağıtık transaction yönetimi ve compensation akışları
- **Transactional Outbox** ve **Inbox (idempotent consumer)** pattern'leri ile güvenilir mesajlaşma
- Kafka ile event-driven iletişim, gRPC ile senkron sorgular
- Production kalitesine yakın, adım adım ve test edilerek ilerleyen bir kod tabanı

---

## 2. Çalışma Kuralları (EN ÖNEMLİ BÖLÜM)

### 2.1 Önce onay, sonra kod
- **Hiçbir adıma onay almadan başlama.** Her adımın başında şu formatta bir plan sun ve onay bekle:
  1. Adımın amacı
  2. Oluşturulacak / değişecek dosyalar
  3. Uygulama yaklaşımı
  4. Bu adımda verilmesi gereken kararlar (varsa)
  5. Yazılacak testler
- Plan onaylanmadan dosya oluşturma, değiştirme ya da bağımlılık ekleme.

### 2.2 Karara bağlanmamış her konuda sor
Bu dosyada karara bağlanmamış her konuda **kendi başına seçim yapma, sor**. Bu kural şunları da kapsar:
- Yeni bir kütüphane / bağımlılık eklemek ya da bir sürüm seçmek
- Yeni bir pattern, katman ya da modül eklemek
- Topic, tablo, endpoint ve event isimlendirmeleri (bölüm 4'teki konvansiyonlar dışında kalanlar)
- Hata yönetimi, retry ve timeout stratejileri
- Bölüm 9'daki "Açık Kararlar" listesinde yer alan her şey

Soru sorarken: **2–4 seçenek**, her biri için kısa trade-off ve gerekçeli **bir öneri** sun.

### 2.3 Bir adım = bir commit
- Roadmap'teki (bölüm 8) her adım tek bir commit olarak tamamlanır.
- Adım bittiğinde sırasıyla:
  1. `mvn clean verify` çalıştır; build ve testler yeşil olmalı.
  2. Yapılanları kısaca özetle.
  3. Roadmap'te adımı `[x]` olarak işaretle.
  4. **Tek satırlık** bir Conventional Commits mesajı öner (ör. `feat(order): add order creation endpoint with outbox`). Body ya da footer ekleme.
- **`git commit` ve `git push` komutlarını asla çalıştırma.** Commit ve push işlemlerini kullanıcı kendisi yapar. `git add`, `git reset`, branch oluşturma gibi repo durumunu değiştiren git komutları da çalıştırılmaz; `git status` ve `git diff` gibi salt okunur komutlar serbesttir.
- Adım sırasında kapsam dışı bir ihtiyaç fark edersen kendin çözme; not al ve ayrı bir adım olarak öner.

### 2.4 Kararları kayıt altına al
Onaylanan her yeni karar, bölüm 10'daki **Karar Günlüğü**ne tarih ve kısa gerekçeyle eklenir. Bölüm 9'dan karara bağlanan madde oradan kaldırılır.

### 2.5 Dil
- Claude Code ile iletişim: **Türkçe**
- Kod, identifier, commit mesajı, README: **İngilizce**
- `docs/` altındaki iç dokümantasyon: Türkçe; yaygın İngilizce yazılım terimleri (bug, debug, commit, event vb.) çevrilmez.

### 2.6 Sadelik: overengineering yok
- Hedef: sade, okunaklı ve kolay anlaşılan kod. Her sınıf, katman, soyutlama ve konfigürasyon **bugünkü somut bir ihtiyaca** karşılık gelir; "ileride lazım olur" gerekçesiyle bir şey eklenmez (YAGNI).
- Sade, eski demek değildir: **sektörde yaygın, güncel best practice'ler** tercih edilir (ör. `record`, framework'ün yerleşik çözümleri). Bir yöntem ne sırf basit göründüğü için eski diye ne de sırf yeni diye seçilir.
- Önce framework'ün ya da mevcut kütüphanenin hazır sunduğu çözüm kullanılır; özel altyapı yazmak gerekçelendirilmelidir.
- Tek implementasyonu olan interface (`XService` + `XServiceImpl`), generic yardımcı, factory/builder ya da ek katman eklenmez; somut bir tekrar veya ihtiyaç ortaya çıktığında eklenir.
- Seçenek sunarken (2.2) öneri, ihtiyacı karşılayan **en sade ve yaygın** seçenektir. Daha karmaşık bir seçenek önerilecekse neden gerekli olduğu açıkça yazılır.
- Mevcut kodda gereksiz karmaşıklık fark edilirse kendin düzeltme; ayrı bir adım olarak öner (2.3).

---

## 3. Tech Stack (Karara Bağlanmış)

| Alan | Seçim |
|---|---|
| Dil | Java 21 |
| Framework | Spring Boot 4.1.x (Spring Framework 7), Spring Cloud 2025.1.x |
| Build | Maven, multi-module monorepo |
| Veritabanı | PostgreSQL, **servis başına ayrı container** (database-per-service) |
| Migration | Liquibase |
| Veri erişimi | Spring Data JPA (outbox/lock sorguları için native query kullanılabilir) |
| Messaging | Apache Kafka (KRaft mode) |
| Event formatı | JSON string (`StringSerializer` / `StringDeserializer`, JSON dönüşümü ObjectMapper ile manuel) |
| Senkron iletişim | gRPC |
| Saga | Orchestration (orchestrator, Order Service içinde) |
| Outbox yayınlama | Polling publisher (`@Scheduled` + `FOR UPDATE SKIP LOCKED`) |
| Servis içi mimari | Layered (Controller → Service → Repository) |
| API Gateway | Spring Cloud Gateway |
| Auth | Keycloak (JWT) |
| Ödeme | Mock payment provider |
| Test | JUnit 5 + Mockito (unit), Testcontainers (integration) |
| Konfigürasyon | `application.properties` |
| Lokal ortam | Docker Compose |
| Observability | Şimdilik kapsam dışı |

> Spring Boot 4 varsayılan olarak Jackson 3 kullanır (`tools.jackson.*`); annotation'lar `com.fasterxml.jackson.annotation` paketinde kalır.

**Onaylanmış sürümler (adım 0.1):**

| Bileşen | Sürüm |
|---|---|
| Spring Boot | 4.1.3 (`spring-boot-starter-parent`) |
| Spring Cloud | 2025.1.5 (Boot ≥4.0 <4.2 uyumlu); BOM ilk kullanıldığı adımda import edilir |
| gRPC | Spring Boot 4.1'in kendi yönettiği Spring gRPC (1.1.x); ayrı sürüm/BOM gerekmez |
| Maven (wrapper) | 3.10.2 |
| Testcontainers image'ları | `postgres:17-alpine`, `apache/kafka-native:4.2.2` (Boot'un Kafka client sürümüyle aynı) |

---

## 4. Mimari

### 4.1 Servisler

| Servis | Sorumluluk | DB |
|---|---|---|
| `api-gateway` | Tek giriş noktası, routing, JWT doğrulama | — |
| `order-service` | Sipariş yaşam döngüsü + **Saga Orchestrator** | `order-db` |
| `inventory-service` | Ürün/stok, rezervasyon ve rezervasyonun serbest bırakılması | `inventory-db` |
| `payment-service` | Mock ödeme alma ve iade | `payment-db` |
| `shipping-service` | Kargo kaydı oluşturma ve iptali | `shipping-db` |
| `notification-service` | Sipariş durum değişikliklerinde bildirim | `notification-db` |

Ortak modüller:
- `common-events`: Kafka command/reply/event sözleşmeleri (DTO'lar)
- `grpc-contracts`: `.proto` dosyaları ve üretilen stub'lar

Outbox ve Inbox altyapısı ortak modülde değil, **her serviste ayrı kopya** olarak tutulur (servisin `entity`/`repository`/`messaging`/`mapper`/`config` paketlerinde). İlk implementasyon `order-service`'tedir; diğer servisler ilk ihtiyaç duydukları adımda kopyalar.

### 4.2 Saga Akışı (Orchestration)

Happy path:
```
POST /orders
  → Order: PENDING            → ReserveStockCommand      → inventory
  ← StockReserved             → ProcessPaymentCommand    → payment
  ← PaymentCompleted          → CreateShipmentCommand    → shipping
  ← ShipmentCreated           → Order: CONFIRMED (+ OrderConfirmed event → notification)
```

Compensation senaryoları:
| Hata | Compensation | Sonuç |
|---|---|---|
| `StockReservationFailed` | — | `CANCELLED` |
| `PaymentFailed` | `ReleaseStockCommand` | `CANCELLED` |
| `ShipmentFailed` | `RefundPaymentCommand` → `ReleaseStockCommand` | `CANCELLED` |

- Order state machine'in kesin durumları adım 5.1'de onaylanacak. Önerilen taslak: `PENDING → STOCK_RESERVED → PAID → CONFIRMED`, hata durumunda `CANCELLING → CANCELLED`.
- Her saga adımı ve state geçişi DB'de kalıcı tutulur. Orchestrator stateless'tır, durumu DB'den okur.
- Compensation command'ları idempotent olmalıdır (aynı `ReleaseStock` iki kez gelirse stok iki kez artmamalı).

### 4.3 Transactional Outbox

- İş verisi ve outbox kaydı **aynı DB transaction'ında** yazılır. Servis kodu Kafka'ya asla doğrudan publish etmez.
- Tablo `outbox_message`: `id (UUID, = messageId)`, `aggregate_type`, `aggregate_id`, `correlation_id`, `topic`, `event_type`, `payload (jsonb)`, `status (PENDING|PUBLISHED|FAILED)`, `attempt_count`, `last_error`, `created_at (= occurredAt)`, `published_at`.
- Yazım `OutboxWriter.save(...)` ile yapılır; `Propagation.MANDATORY` sayesinde çağıranın transaction'ı zorunludur.
- Polling publisher:
  - `@Scheduled` ile batch halinde okur, `SELECT ... FOR UPDATE SKIP LOCKED` kullanır (birden fazla instance güvenli çalışır).
  - Kafka producer: `acks=all`, `enable.idempotence=true`.
  - Mesaj key'i = `aggregate_id`; aynı siparişin mesajları aynı partition'da sıralı kalır.
  - Başarılı gönderimde kayıt `PUBLISHED` olarak işaretlenir. Hata durumunda `attempt_count` artar ve `last_error` yazılır; `outbox.publisher.max-attempts` (varsayılan 5) aşılınca kayıt `FAILED` olur ve bir daha denenmez. Temizleme ya da arşivleme stratejisi ve FAILED kayıtların kurtarılması açık karardır (6.1).
  - Ayarlar: `outbox.publisher.enabled`, `poll-interval`, `batch-size`, `max-attempts`, `send-timeout`.

### 4.4 Inbox / Idempotent Consumer

- Teslim garantisi **at-least-once**'tır; tüm consumer'lar idempotent olmalıdır.
- Her consumer, işlenen `messageId`'yi bir `inbox` (processed_messages) tablosuna iş verisiyle **aynı transaction'da** yazar. Duplicate mesaj atlanır.

### 4.5 Kafka Mesaj Standardı

- Değer: JSON string. Header'lar: `messageId`, `correlationId` (sagaId/orderId), `eventType`, `occurredAt`.
- Mesaj tipleri:
  - **Command**: orchestrator'dan servise ("şunu yap")
  - **Reply**: servisten orchestrator'a ("yaptım / yapamadım")
  - **Event**: domain'de olan bir olay (ör. notification için `OrderConfirmed`)
- Header değerleri UTF-8 string'dir: `messageId` ve `correlationId` UUID, `eventType` sade sözleşme adı (`ReserveStockCommand`, `StockReserved`, `OrderConfirmed`; Java FQCN değil), `occurredAt` ISO-8601 UTC (`Instant.toString()`). Metadata yalnızca header'larda taşınır; value saf payload JSON'udur. Kodda `MessageEnvelope<T>` (metadata + payload) kullanılır.
- Topic isimlendirme: **mesaj tipi başına bir topic**, `<owner-service>.<message-name>.<command|reply|event>.v<N>` (kebab-case).
  - Owner: command topic'inde işi yapan servis, reply/event topic'inde üreten servis.
  - Command adından `Command` eki atılır (`ReserveStockCommand` → `inventory.reserve-stock.command.v1`).
  - Her reply tipi ayrı topic'tir (`inventory.stock-reserved.reply.v1`, `inventory.stock-reservation-failed.reply.v1`).
  - Tüm isimler `common-events` modülündeki `Topics` sınıfında literal sabit olarak tutulur.

### 4.6 gRPC

- Yalnızca **senkron okuma** ihtiyaçları için kullanılır (ör. sipariş öncesi stok/ürün bilgisi sorgusu).
- Saga adımları ve state değiştiren işlemler **gRPC ile yapılmaz**, Kafka üzerinden yürür.
- Hangi çağrıların gRPC olacağı adım 7.1'de onaylanacak.

---

## 5. Kod Konvansiyonları

### 5.1 Paket yapısı (Layered)
```
com.<groupId>.<service>
 ├── controller     # REST controller'lar
 ├── grpc           # gRPC server/client
 ├── service        # iş mantığı
 ├── saga           # (yalnızca order-service) orchestrator ve state machine
 ├── repository
 ├── entity
 ├── dto            # request/response DTO'ları
 ├── messaging      # Kafka listener'ları ve outbox yazımı
 ├── mapper
 ├── config
 └── exception
```

### 5.2 DTO kuralları
Tüm DTO'larda (REST request/response ve Kafka mesajları):
- Sınıf seviyesinde `@JsonInclude(JsonInclude.Include.NON_NULL)`
- **Her alanda** `@JsonProperty`
- Immutable olabilenler için `record` tercih edilir.
- Lombok sınırlı kullanılır: entity'lerde `@Getter`, `@Setter`, `@NoArgsConstructor`; her yerde `@Slf4j` ve `@RequiredArgsConstructor`. Entity'lerde `@Data` ve `@EqualsAndHashCode` kullanılmaz; DTO'lar `record`'dur.

### 5.3 Genel
- Eklenen ya da değiştirilen koda yorum satırı yazılmaz (`//`, `/* */`, Javadoc dahil); kod, anlamlı isimlendirmeyle kendini açıklamalıdır.
- Entity'ler controller'dan dışarı sızmaz; mapping `mapper` katmanında yapılır.
- Para tutarları `BigDecimal` + para birimi alanı ile tutulur, `double` kullanılmaz.
- ID'ler UUID'dir.
- Global exception handling `@RestControllerAdvice` ile yapılır; hata yanıtı formatı tek tiptir: RFC 7807 `ProblemDetail` (`application/problem+json`); validation hataları `errors` property'sinde `{field, message}` listesi.
- Konfigürasyon `application.properties` ile yönetilir (YAML kullanılmaz; profile'a özel dosyalar `application-<profile>.properties`). Sırlar ortam değişkeninden okunur, repoya commit edilmez.
- Her DB şeması değişikliği bir Liquibase changeset'tir. Mevcut changeset'ler değiştirilmez, yenisi eklenir.

---

## 6. Test Kuralları

- Her adım kendi testleriyle birlikte commit'lenir; test olmadan adım tamamlanmış sayılmaz.
- **Unit test:** JUnit 5 + Mockito; service ve saga mantığı mutlaka test edilir.
- **Integration test:** Testcontainers (PostgreSQL + Kafka). Outbox yayınlama, inbox idempotency ve Liquibase migration'ları gerçek container ile test edilir.
- Compensation senaryoları için de test yazılır.
- Test isimlendirme: `methodName_condition_expectedResult` (ör. `reserveStock_insufficientQuantity_returnsFailedReply`).

---

## 7. Lokal Ortam ve Araçlar

- `docker-compose.yml`: Kafka (KRaft), Kafka UI, servis başına PostgreSQL, Keycloak.
- Her servis için `README` altında çalıştırma talimatı tutulur.
- **Postman collection** `postman/` klasöründe tutulur ve **her endpoint değişikliğinde aynı commit içinde güncellenir** (Keycloak token alma isteği dahil).

---

## 8. Roadmap

Her madde tek bir commit'tir. Sıra ve kapsam, adım başlamadan önce onayla değiştirilebilir.

### Faz 0 — Temel
- [x] 0.1 Spring Initializr ile ayrı ayrı oluşturulmuş servisleri (`order`, `inventory`, `payment`, `shipping`) root parent POM altında multi-module yapıya dönüştür: ortak sürüm/bağımlılık yönetimini parent'a taşı, tek Maven wrapper bırak, `.editorconfig` ve README iskeletini ekle (sürümler burada onaylanır)
- [x] 0.1.1 Servis seviyesindeki artık Maven wrapper, `.gitignore`/`.gitattributes` ve `HELP.md` dosyalarını kaldır; `.idea/`'yı git takibinden çıkar
- [x] 0.2 `docker-compose.yml`: Kafka (KRaft) + Kafka UI + PostgreSQL container'ları
- [x] 0.2.1 Servislerin lokal DB bağlantı konfigürasyonu (root `.env`'den datasource)
- [x] 0.2.2 Servislere ayrı HTTP portları (eşzamanlı çalışma) + `spring.jpa.open-in-view=false`
- [x] 0.3 `common-events`: mesaj zarfı, header standardı, topic isimlendirme
- [x] 0.4 `order-service`: Outbox entity + polling publisher altyapısı (+ Testcontainers testi)
- [x] 0.5 `order-service`: Inbox / idempotent consumer altyapısı (+ test)

### Faz 1 — Order Service
- [x] 1.1 Order entity, Liquibase changeset'leri, repository
- [x] 1.2 `POST /orders`, `GET /orders/{id}`; sipariş ve outbox kaydı aynı transaction'da + Postman
- [x] 1.2.1 Kullanılmayan messaging kodunu kaldır, outbox publisher'ı sadeleştir (`MessageType`, kullanılmayan property alanları, `TransactionTemplate` yerine `@Transactional`)

### Faz 2 — Inventory Service
- [x] 2.1 Product/Stock entity'leri, seed data, ürün listeleme endpoint'i
- [ ] 2.2 `ReserveStockCommand` consumer; rezervasyon ve reply (concurrency/locking stratejisi onaylanır)
- [ ] 2.3 `ReleaseStockCommand` (compensation, idempotent)

### Faz 3 — Payment Service
- [ ] 3.1 Mock payment provider (başarılı / başarısız / gecikmeli senaryolar; tetikleme yöntemi onaylanır)
- [ ] 3.2 `ProcessPaymentCommand` ve `RefundPaymentCommand` consumer'ları

### Faz 4 — Shipping Service
- [ ] 4.1 Shipment entity, `CreateShipmentCommand` consumer
- [ ] 4.2 `CancelShipmentCommand` (gerekirse)

### Faz 5 — Saga Orchestrator
- [ ] 5.1 Order state machine ve saga state persistence
- [ ] 5.2 Happy path uçtan uca (reply consumer'ları + command gönderimi)
- [ ] 5.3 Compensation akışları
- [ ] 5.4 Timeout, retry ve DLT stratejisi

### Faz 6 — Dayanıklılık
- [ ] 6.1 Outbox temizleme/arşivleme, publisher hata yönetimi
- [ ] 6.2 Eşzamanlılık testleri (aynı ürüne paralel siparişler)

### Faz 7 — gRPC
- [ ] 7.1 `grpc-contracts` modülü ve `.proto` tanımları
- [ ] 7.2 Inventory gRPC server + Order gRPC client

### Faz 8 — API Gateway
- [ ] 8.1 Spring Cloud Gateway routing

### Faz 9 — Güvenlik
- [ ] 9.1 Keycloak realm/client ayarları (docker-compose'a import)
- [ ] 9.2 Gateway'de JWT doğrulama (+ servis seviyesi yaklaşımı onaylanır)

### Faz 10 — Notification Service
- [ ] 10.1 Order event'lerini dinleme ve bildirim (kanal onaylanır)

### Faz 11 — Kapanış
- [ ] 11.1 README: mimari diyagram, saga akışı, çalıştırma rehberi
- [ ] 11.2 Postman collection son hali, uçtan uca demo senaryoları

---

## 9. Açık Kararlar (İlgili adımda sorulacak)

| Konu | Öneri | Adım |
|---|---|---|
| Stok rezervasyonunda locking | Optimistic locking (`@Version`) + retry | 2.2 |
| Mock ödeme senaryosu tetikleme | Tutar ya da özel alan bazlı deterministik kural | 3.1 |
| Saga timeout yönetimi | Scheduled timeout checker | 5.4 |
| Retry / DLT | Spring Kafka `DefaultErrorHandler` + DLT | 5.4 |
| Outbox ve inbox kayıt temizleme | Belirli süre sonra silme job'u | 6.1 |
| Servis seviyesinde JWT doğrulama | Yalnızca gateway mi, her servis resource server mı | 9.2 |
| Bildirim kanalı | Log + DB kaydı (mock e-posta) | 10.1 |

---

## 10. Karar Günlüğü

| Tarih | Karar | Gerekçe |
|---|---|---|
| 2026-12-07 | Tech stack ve mimari (bölüm 3) belirlendi | Proje başlangıç tercihleri |
| 2026-12-07 | Repo adı: `order-fulfillment-saga` | Tanımlayıcı, GitHub aramasında kolay bulunur |
| 2026-12-07 | Commit ve push kullanıcı tarafından yapılır; Claude Code yalnızca tek satırlık Conventional Commits mesajı önerir | Git geçmişi üzerinde tam kontrol kullanıcıda kalır |
| 2026-12-07 | Konfigürasyon formatı: `application.properties` | Kullanıcı tercihi |
| 2026-12-07 | groupId `io.github.alitalhacoban`, base package `io.github.alitalhacoban.orderfulfillment.<service>` | Initializr çıktısıyla zaten uyumluydu; paket taşımaya gerek yok |
| 2026-12-07 | Lombok sınırlı: entity'lerde getter/setter/no-args, `@Slf4j`, `@RequiredArgsConstructor`; `@Data`/`@EqualsAndHashCode` yok, DTO'lar `record` | Boilerplate azalır; JPA'daki equals/hashCode ve lazy loading tuzaklarından kaçınılır |
| 2026-12-07 | Virtual threads açık (`spring.threads.virtual.enabled=true`) | I/O ağırlıklı servislerde ölçeklenme; Java 21 ve Boot 4 ile olgun |
| 2026-12-07 | Test isimlendirme: `methodName_condition_expectedResult` | Kısa, grep'lenebilir, ek annotation gerektirmez |
| 2026-12-07 | Liquibase master changelog: `db/changelog/db.changelog-master.yaml` (Boot varsayılan yolu); "YAML yok" kuralı yalnızca konfigürasyon için geçerli | Boot varsayılanı, ek ayar gerektirmez |
| 2026-12-07 | Girinti: 4 boşluk; XML/YAML/JSON 2 boşluk (`.editorconfig`) | Java topluluk standardı; ileride diff gürültüsü olmaz |
| 2026-12-07 | Spring Cloud 2025.1.5; BOM ilk kullanıldığı adımda import edilir. gRPC sürümü Boot 4.1 tarafından yönetilir | start.spring.io uyumluluk aralığı doğrulandı; kullanılmayan konfigürasyon eklenmez |
| 2026-12-07 | Testcontainers image'ları sabit: `postgres:17-alpine`, `apache/kafka-native:4.2.2`; docker-compose (0.2) da aynılarını kullanır | Tekrarlanabilir build; Kafka sürümü Boot'un client sürümüyle aynı |
| 2026-12-07 | Kafka UI: `kafbat/kafka-ui:v1.5.1`, host portu 8090 | provectuslabs/kafka-ui bakımsız; kafbat aktif fork. 8090, servislerin olası 8080'i ile çakışmaz |
| 2026-12-07 | Compose sırları `.env` (gitignore) + commit'lenen `.env.example` şablonu ile verilir | Sırların repoya girmemesi kuralına uyar |
| 2026-12-07 | Kafka'da `auto.create.topics.enable=false`; topic'ler bilinçli oluşturulur | Typo'lar sessizce yeni topic yaratmaz; partition sayısı kontrol altında |
| 2026-12-07 | Postgres host portları: order 5433, inventory 5434, payment 5435, shipping 5436 (notification ileride 5437) | Lokal kurulu bir Postgres'in 5432'siyle çakışmaz |
| 2026-12-07 | Compose'da sabit `container_name` kullanılmaz; Kafka volume'u bir `kafka-init` servisiyle `chown 1000` yapılır | Başka projelerin container isimleriyle çakışma önlenir; kafka-native non-root (appuser) çalışmaya devam eder |
| 2026-12-07 | Servis modüllerinde Maven wrapper, `.gitignore` ve `.gitattributes` tutulmaz; hepsi yalnızca root'ta. `.idea/` git'te takip edilmez | Tek wrapper ve tek kural seti; kopyalar root'la birebir aynıydı, zamanla ayrışma riski taşıyordu |
| 2026-12-07 | Kafka topic'leri mesaj tipi başına: `<owner-service>.<message-name>.<command\|reply\|event>.v<N>`; her reply tipi (başarılı/başarısız) ayrı topic | Her listener tek tip alır, dispatch gerekmez. Bilinen risk: topic'ler arası sıra garantisi yok (ör. reserve/release); orchestrator compensation'ı ilgili reply'dan sonra gönderdiği için pratikte sorun beklenmez, kalan risk idempotency (2.3) ve 5.x'te ele alınır |
| 2026-12-07 | Mesaj metadata'sı (`messageId`, `correlationId`, `eventType`, `occurredAt`) yalnızca Kafka header'larında; value saf payload JSON'u | Bölüm 4.5 ile uyumlu; consumer payload'ı açmadan dedup yapabilir, tek kaynak |
| 2026-12-07 | `eventType` değeri sade sözleşme adı (`ReserveStockCommand`), Java FQCN değil | Okunaklı; paket refactor'ı sözleşmeyi kırmaz |
| 2026-12-07 | `common-events` framework'ten bağımsız (Kafka/Spring yok); somut command/reply/event DTO'ları onları kullanan adımda eklenir | Kullanılmayan kod eklenmez; alanlar ilgili adımda netleşir. Header ↔ envelope eşlemesi `common-messaging`'de (0.4) |
| 2026-12-07 | Koda yorum satırı eklenmez (`//`, `/* */`, Javadoc dahil) | Kullanıcı tercihi; kod isimlendirmeyle kendini açıklamalı |
| 2026-12-07 | Servisler DB bilgilerini root `.env`'den `spring.config.import=optional:file:.env[.properties]` (ve `../.env`) ile okur; host/port `<SERVICE>_DB_HOST`/`_PORT` ile override edilebilir, varsayılanlar compose portları | Compose ile tek kaynak, IDE'de ek ayar yok; sırlar repoya girmez, gerçek env var'lar önceliklidir |
| 2026-12-07 | HTTP portları: order 8081, inventory 8082, payment 8083, shipping 8084 (notification ileride 8085); 8080 api-gateway'e ayrılır. `SERVER_PORT` ile override edilebilir | Servisler lokalde aynı anda çalışabilir; dış giriş noktası alışılmış portta kalır |
| 2026-12-07 | `spring.jpa.open-in-view=false` (tüm servisler) | Lazy loading view katmanına sızmaz, DB bağlantısı request boyunca tutulmaz; entity'ler zaten controller'dan dışarı çıkmaz |
| 2026-12-07 | Outbox/Inbox ortak modülde değil, servis başına kopya; `common-messaging` modülü oluşturulmaz. İlk kopya `order-service`'te (0.4/0.5), diğer servisler ilk ihtiyaç duydukları adımda kopyalar. Auto-config yok, normal component scan | Kullanıcı tercihi: servisler ortak bir kütüphaneye bağlanmadan bağımsız evrilir; bedeli kod tekrarı |
| 2026-12-07 | Outbox tablosu `outbox_message`; taslağa ek olarak `topic`, `correlation_id`, `last_error` kolonları. `id` = messageId, `created_at` = occurredAt | Satır kendi başına gönderilebilir; Kafka key (`aggregate_id`) ile `correlationId` ayrışabilir; hata DB'den görülebilir |
| 2026-12-07 | Outbox gönderim hatası: `attempt_count++`, `last_error`; `outbox.publisher.max-attempts` (varsayılan 5) sonrası `FAILED`, tekrar denenmez. Varsayılanlar: poll 1s, batch 100, send-timeout 10s | Zehirli satır izole edilir. Bilinen risk: ~1 dk'dan uzun broker kesintisinde mesajlar FAILED olur; kurtarma 6.1'de |
| 2026-12-07 | Kafka producer: `acks=all`, `enable.idempotence=true` (`application.properties`); bootstrap `KAFKA_BOOTSTRAP_SERVERS` (varsayılan `localhost:9092`) | Bölüm 4.3 ile uyumlu; compose portuyla aynı varsayılan |
| 2026-12-07 | Liquibase changeset dosyaları `db/changelog/changes/NNNN-<açıklama>.yaml`; changeset id = dosya adı, author `order-fulfillment-saga` | Sıralı, okunaklı, master changelog'da tek tek include edilir |
| 2026-12-07 | Inbox tablosu `inbox_message`, PK `message_id`; kolonlar `correlation_id`, `event_type`, `topic`, `processed_at`; payload tutulmaz | outbox_message ile simetrik; her mesaj tipini servis içinde tek listener işlediği için consumer adı gerekmez |
| 2026-12-07 | Inbox dedup: native `INSERT ... ON CONFLICT (message_id) DO NOTHING`, 0 satır = duplicate | Atomik, eşzamanlı teslimlerde güvenli (ikinci tx unique index'te bekler); exception yok, tx rollback-only olmaz |
| 2026-12-07 | Consumer API: `InboxProcessor.process(record, payloadType, handler)` tek transaction'da header→envelope dönüşümü, inbox kaydı ve handler'ı çalıştırır; bozuk header/payload `InvalidMessageException` (retry/DLT 5.4) | Dedup unutulamaz; handler'ın outbox yazımı inbox kaydıyla atomik |
| 2026-12-07 | Kafka consumer: `group-id=${spring.application.name}`, `auto-offset-reset=earliest`, `enable-auto-commit=false` | İlk açılışta mesaj kaçmaz; idempotency sayesinde tekrar okumak güvenli |
| 2026-12-07 | Sipariş modeli iki tablo: `orders` (`order` SQL'de rezerve) + `order_item` (FK, on delete cascade); JPA'da `@OneToMany` cascade ALL + orphanRemoval | İlişkisel ve sorgulanabilir; kalem bazlı command üretmek kolay |
| 2026-12-07 | `OrderStatus` taslağın tamamıyla eklendi (`PENDING, STOCK_RESERVED, PAID, CONFIRMED, CANCELLING, CANCELLED`); kesin state machine 5.1'de | Kullanıcı tercihi: model baştan tam görünür; kolon varchar, değişiklik migration gerektirmez |
| 2026-12-07 | `orders`'ta `@Version` (optimistic locking); `created_at`/`updated_at` `Clock` ile manuel set edilir | Saga reply'ları aynı siparişi eşzamanlı güncelleyebilir; zaman testte deterministik, outbox/inbox ile tutarlı |
| 2026-12-07 | Para birimi sipariş seviyesinde (`orders.currency char(3)`, `total_amount numeric(19,2)`); `order_item.unit_price numeric(19,2)` currency'siz | Karışık para birimli sipariş imkânsız; ödeme tek tutar/tek currency |
| 2026-12-07 | Entity ID'leri uygulamada (`UUID.randomUUID()`) üretilir; version alanı wrapper `Long` | Spring Data `isNew` kararını version'dan verir, yeni kayıtta gereksiz merge/SELECT olmaz |
| 2026-12-07 | `POST /orders` sipariş ile aynı transaction'da `ReserveStockCommand` outbox kaydı yazar (`aggregate_type=Order`, key ve `correlationId` = orderId); 5.2'de command üretimi orchestrator'a taşınır | Saga'nın ilk adımı 2.2'de hemen tüketilebilir; ara bir `OrderCreated` event'ine gerek kalmaz |
| 2026-12-07 | `ReserveStockCommand` payload'ı: `orderId`, `items[{productId, quantity}]`; `common-events/command` paketinde, `EVENT_TYPE` sabitiyle. `common-events` yalnızca `jackson-annotations`'a bağımlıdır | Fiyat inventory'nin işi değil; annotation bağımlılığı framework bağımsızlığını bozmaz |
| 2026-12-07 | Topic'leri üreten servis `NewTopic` bean'i (KafkaAdmin) ile oluşturur; 3 partition, replication 1 | Auto-create kapalıyken topic'in varlığı garanti; lokal tek broker |
| 2026-12-07 | Hata yanıt formatı: `ProblemDetail` (RFC 7807); `@RestControllerAdvice` `ResponseEntityExceptionHandler`'ı extend eder; validation hataları `errors` (`{field, message}`); beklenmeyen hatalar 500 ve detay sızdırılmaz | Standart, Spring'in yerleşik desteği, ek DTO gerektirmez |
| 2026-12-07 | Sipariş kalemlerinde `unitPrice` istekten gelir, toplam sunucuda hesaplanır; `customerId` request body'de | Inventory fiyat sorgusu (gRPC) 7.2'de, JWT 9.2'de gelir; o adımlarda kontrat güncellenir |
| 2026-12-07 | Sipariş validation'ı: `currency` `^[A-Z]{3}$`, `items` boş değil, `quantity >= 1`, `unitPrice > 0` ve en fazla 2 ondalık; aynı `productId` iki kez → 400 | Kolon tipleriyle (`numeric(19,2)`, `char(3)`) uyumlu; rezervasyon kalem bazında tekil olur |
| 2026-12-07 | `POST /orders` → `201 Created` + `Location`; `GET /orders/{id}` bulunamazsa 404 ProblemDetail | REST konvansiyonu |
| 2026-12-07 | Sadelik ilkesi (bölüm 2.6): overengineering yok, YAGNI; sektörde yaygın güncel best practice'ler tercih edilir, öneriler en sade seçeneği gösterir | Kullanıcı tercihi: kod sade ve anlaşılır kalmalı, ama eski yöntemlere bağlı kalmadan |
| 2026-12-07 | Outbox publisher ayarlarının tek kaynağı `application.properties`; `OutboxPublisherProperties`'te `@DefaultValue` yok, yalnızca kodda okunan alanlar (`batch-size`, `max-attempts`, `send-timeout`). Publisher transaction'ı `@Transactional` ile açılır | Varsayılanlar üç yerde tekrar ediyordu; `@Scheduled`/`@ConditionalOnProperty` zaten property'den okur. `@Transactional` + `@Scheduled` proxy üzerinden çalışan yaygın kullanım |
| 2026-12-07 | Postman: v2.1 JSON tek collection (`postman/order-fulfillment-saga.postman_collection.json`) + `local.postman_environment.json` | Her Postman sürümüne import edilir |
| 2026-12-07 | Inventory'de ürün ve stok tek tablo: `product` (`id`, `sku` unique, `name`, `unit_price numeric(19,2)`, `currency char(3)`, `available_quantity int`, `CHECK >= 0`); locking 2.2'de | Katalog güncellemesi yok, ayrı stock tablosu bugün ihtiyaç karşılamıyor; rezervasyon kayıtları 2.2'de ayrı tabloda |
| 2026-12-07 | Ürün fiyatı (`unit_price` + `currency`) inventory'de tutulur | Listeleme sipariş için gereken fiyatı gösterir; 7.2'deki gRPC fiyat sorgusu aynı veriyi kullanır |
| 2026-12-07 | Seed data her ortamda çalışan Liquibase changeset'i (`0002-seed-products`), sabit UUID'ler: `2222…` SKU-KEYBOARD 10.50/100, `3333…` SKU-MOUSE 5.00/100, `4444…` SKU-MONITOR 199.90/10, `5555…` SKU-HEADSET 49.99/3, `6666…` SKU-WEBCAM 39.00/0 (EUR) | Ek kod yok; Postman sipariş isteğindeki ürün ID'leri gerçek ürünlere karşılık gelir; stoksuz ürün `StockReservationFailed` demosu için |
| 2026-12-07 | `GET /products` sayfalı: `Pageable` + `PagedModel` (`{content, page}`), varsayılan `size=20`, `sort=sku`; bilinmeyen sort property'si (`PropertyReferenceException`) → 400 ProblemDetail | Spring Data'nın yerleşik, stabil JSON formatı; global serialization ayarı gerektirmez. Hatalı istek 500 dönmez |
