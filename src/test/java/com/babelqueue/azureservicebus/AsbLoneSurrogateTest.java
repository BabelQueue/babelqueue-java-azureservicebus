package com.babelqueue.azureservicebus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.azure.core.util.BinaryData;
import com.azure.core.util.IterableStream;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusReceivedMessage;
import com.azure.messaging.servicebus.ServiceBusReceiverClient;
import com.azure.messaging.servicebus.ServiceBusSenderClient;
import java.util.List;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * ADR-0045: a body carrying an unpaired UTF-16 surrogate escape is not a valid envelope (core 1.17.0 rejects it), so
 * it is poison: the handler is never called, with a dead-letter sender the ADR-0035 record is written and the message
 * completed, without one the message is abandoned.
 */
class AsbLoneSurrogateTest {

    private static final String URN = "urn:babel:orders:created";
    // The six characters \ud800 (a JSON escape for a lone high surrogate), not the surrogate itself.
    private static final String BARE = "{\"data\":{\"a\":\"\\ud800\"}}";
    private static final String FULL = "{\"job\":\"" + URN + "\",\"trace_id\":\"t\",\"data\":{\"a\":\"\\ud800\"},"
        + "\"meta\":{\"id\":\"m\",\"queue\":\"orders\",\"schema_version\":1,\"created_at\":1},\"attempts\":0}";

    private static ServiceBusReceivedMessage received(String body) {
        ServiceBusReceivedMessage msg = mock(ServiceBusReceivedMessage.class);
        when(msg.getBody()).thenReturn(BinaryData.fromString(body));
        when(msg.getDeliveryCount()).thenReturn(1L);
        return msg;
    }

    private static ServiceBusReceiverClient receiverFor(ServiceBusReceivedMessage message) {
        ServiceBusReceiverClient receiver = mock(ServiceBusReceiverClient.class);
        when(receiver.receiveMessages(anyInt())).thenReturn(new IterableStream<>(List.of(message)));
        when(receiver.getEntityPath()).thenReturn("orders");
        return receiver;
    }

    @Test
    void loneSurrogateBodyIsNeverHandledAndIsWrittenAsPoisonWhenASenderIsSet() {
        for (String body : new String[] { BARE, FULL }) {
            ServiceBusReceivedMessage message = received(body);
            ServiceBusReceiverClient receiver = receiverFor(message);
            ServiceBusSenderClient sender = mock(ServiceBusSenderClient.class);
            int[] handled = {0};

            AsbConsumer.builder(receiver).handler(URN, (env, msg) -> handled[0]++).deadLetterSender(sender)
                .build().poll();

            assertEquals(0, handled[0], body);
            ArgumentCaptor<ServiceBusMessage> sent = ArgumentCaptor.forClass(ServiceBusMessage.class);
            verify(sender, times(1)).sendMessage(sent.capture());
            JSONObject block = new JSONObject(sent.getValue().getBody().toString()).getJSONObject("dead_letter");
            assertEquals("poison", block.getString("reason"));
            assertEquals("orders", block.getString("original_queue"));
            verify(receiver).complete(message);
            verify(receiver, never()).abandon(any(ServiceBusReceivedMessage.class));
        }
    }

    @Test
    void loneSurrogateBodyWithoutASenderIsAbandonedNotHandled() {
        ServiceBusReceivedMessage message = received(FULL);
        ServiceBusReceiverClient receiver = receiverFor(message);
        int[] handled = {0};

        AsbConsumer.builder(receiver).handler(URN, (env, msg) -> handled[0]++).build().poll();

        assertEquals(0, handled[0]);
        verify(receiver).abandon(message);
        verify(receiver, never()).complete(any(ServiceBusReceivedMessage.class));
    }
}
