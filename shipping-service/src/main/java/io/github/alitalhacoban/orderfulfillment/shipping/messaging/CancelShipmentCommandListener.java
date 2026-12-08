package io.github.alitalhacoban.orderfulfillment.shipping.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.CancelShipmentCommand;
import io.github.alitalhacoban.orderfulfillment.shipping.service.ShipmentService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class CancelShipmentCommandListener {

    private final InboxProcessor inboxProcessor;
    private final ShipmentService shipmentService;

    @KafkaListener(topics = Topics.SHIPPING_CANCEL_SHIPMENT_COMMAND)
    void onMessage(ConsumerRecord<String, String> record) {
        inboxProcessor.process(record, CancelShipmentCommand.class, shipmentService::cancel);
    }
}
