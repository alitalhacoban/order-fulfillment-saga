# FAILED outbox kayıtlarının kurtarılması

Outbox publisher, gönderemediği bir mesajı üstel backoff ile tekrar dener. Bekleme süreleri 1s, 2s, 4s… şeklinde artar ve en fazla `outbox.publisher.retry-max-delay` (60s) olur. `outbox.publisher.max-attempts` (15) denemeden sonra kayıt `FAILED` olur; bu, yaklaşık 9–10 dakikalık kesintiye karşılık gelir. `FAILED` kayıtlar tekrar denenmez ve temizleme job'u tarafından silinmez. Kurtarma manuel yapılır.

Aşağıdaki sorgular, ilgili servisin veritabanında çalıştırılır: `order-db`, `inventory-db`, `payment-db` ya da `shipping-db`.

## 1. FAILED kayıtları listele

```sql
SELECT id, topic, event_type, aggregate_id, attempt_count, last_error, created_at
FROM outbox_message
WHERE status = 'FAILED'
ORDER BY created_at;
```

`last_error` kolonuna bakarak hatanın sebebini belirle:

- **Geçici hata** (broker kesintisi, timeout): Sebep ortadan kalktıktan sonra kaydı yeniden kuyruğa al.
- **Kalıcı hata** (ör. topic yok, mesaj çok büyük): Önce sebebi düzelt. Mesaj gönderilmemeli ise kaydı `FAILED` olarak bırak.

## 2. Yeniden kuyruğa al

Tek bir kayıt için:

```sql
UPDATE outbox_message
SET status = 'PENDING', attempt_count = 0, next_attempt_at = now(), last_error = NULL
WHERE id = '<message-id>' AND status = 'FAILED';
```

Tüm FAILED kayıtlar için:

```sql
UPDATE outbox_message
SET status = 'PENDING', attempt_count = 0, next_attempt_at = now(), last_error = NULL
WHERE status = 'FAILED';
```

Publisher kaydı bir sonraki poll'da gönderir. Bu işlem güvenlidir:

- Consumer'lar idempotent olduğu için (inbox) tekrar gönderim sorun yaratmaz.
- Saga, geç gelen reply'ları mevcut sipariş durumuna göre değerlendirir.

## 3. Temizleme

- `PUBLISHED` outbox kayıtları (`published_at`) ve inbox kayıtları (`processed_at`), `message.cleanup.retention` (7 gün) süresinden eskiyse silinir.
- Silme işini `MessageCleanupJob` yapar: her `message.cleanup.interval` (1 dk) çalışmasında, tablo başına en fazla `message.cleanup.batch-size` (1000) satır siler.
- `PENDING` ve `FAILED` kayıtlar silinmez.
