package io.lxmf.rns.impl;

import org.msgpack.core.MessageFormat;
import org.msgpack.core.MessagePack;
import org.msgpack.core.MessageUnpacker;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Decodes the packed responses of the native Reticulum API to plain Java values. */
final class MsgPackHelper {

    private MsgPackHelper() {}

    /** Msgpack-decode bytes to a Java object (null/Boolean/Integer/Long/Double/byte[]/List/Map). */
    static Object unpack(byte[] bytes) throws IOException {
        if (bytes == null || bytes.length == 0) return null;
        try (MessageUnpacker unpacker = MessagePack.newDefaultUnpacker(bytes)) {
            return unpackValue(unpacker);
        }
    }

    private static Object unpackValue(MessageUnpacker u) throws IOException {
        MessageFormat fmt = u.getNextFormat();
        switch (fmt.getValueType()) {
            case NIL:
                u.unpackNil();
                return null;
            case BOOLEAN:
                return u.unpackBoolean();
            case INTEGER: {
                long l = u.unpackLong();
                return (l >= Integer.MIN_VALUE && l <= Integer.MAX_VALUE) ? (int) l : l;
            }
            case FLOAT:
                return u.unpackDouble();
            case BINARY: {
                int len = u.unpackBinaryHeader();
                return u.readPayload(len);
            }
            case STRING:
                return u.unpackString();
            case ARRAY: {
                int size = u.unpackArrayHeader();
                List<Object> list = new ArrayList<>(size);
                for (int i = 0; i < size; i++) list.add(unpackValue(u));
                return list;
            }
            case MAP: {
                int size = u.unpackMapHeader();
                Map<Object, Object> map = new LinkedHashMap<>(size * 2);
                for (int i = 0; i < size; i++) {
                    Object k = unpackValue(u);
                    Object v = unpackValue(u);
                    map.put(k, v);
                }
                return map;
            }
            default:
                throw new IOException("Unsupported msgpack value type: " + fmt);
        }
    }
}
