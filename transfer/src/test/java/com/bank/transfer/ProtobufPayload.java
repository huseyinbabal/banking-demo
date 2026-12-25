package com.bank.transfer;

import com.bank.transfer.events.v1.TransferFinished;
import com.google.protobuf.InvalidProtocolBufferException;
import java.nio.ByteBuffer;
import java.util.Arrays;

/** {@code outbox}'taki baytlar: 0x00, dört baytlık şema kimliği, tür bilgisi ve mesaj. */
public final class ProtobufPayload {

  private static final int TYPE_LENGTH_AT = 1 + Integer.BYTES;

  private ProtobufPayload() {}

  public static int schemaIdOf(byte[] payload) {
    if (payload[0] != 0) {
      throw new AssertionError("Mesaj Protobuf değil: " + payload[0]);
    }
    return ByteBuffer.wrap(payload, 1, Integer.BYTES).getInt();
  }

  public static byte[] messageOf(byte[] payload) {
    schemaIdOf(payload);
    var start = TYPE_LENGTH_AT + 1 + payload[TYPE_LENGTH_AT];
    return Arrays.copyOfRange(payload, start, payload.length);
  }

  public static TransferFinished transferIn(byte[] payload) {
    try {
      return TransferFinished.parseFrom(messageOf(payload));
    } catch (InvalidProtocolBufferException e) {
      throw new AssertionError(e);
    }
  }
}
