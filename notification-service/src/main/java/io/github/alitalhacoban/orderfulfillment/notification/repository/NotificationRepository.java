package io.github.alitalhacoban.orderfulfillment.notification.repository;

import io.github.alitalhacoban.orderfulfillment.notification.entity.Notification;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface NotificationRepository extends JpaRepository<Notification, UUID> {
}
