package io.atlas.platform.runtime;

import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

/**
 * Optional command authenticity (audit F-14). With {@code ATLAS_COMMAND_SIGNING_KEYS=ui-1:<base64 secret>,…}
 * every command must carry the Kafka header {@code atlas-signature: v1=<keyId>:<base64 HMAC-SHA256>} computed
 * over {@code <record key> + "\n" + <record value>} with that key. Whoever can write to the topic but does not
 * hold a key (for example another holder of a shared Kafka login) cannot make the agent run anything.
 * Several keys may be listed at once, so a key can be rotated without downtime.
 */
final class CommandSignature {
    static final String HEADER = "atlas-signature";
    private final Map<String, byte[]> keys;

    private CommandSignature(Map<String, byte[]> keys) {
        this.keys = keys;
    }

    static CommandSignature parse(String spec) {
        Map<String, byte[]> keys = new LinkedHashMap<>();
        if (spec != null) {
            for (String entry : spec.split(",")) {
                String trimmed = entry.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }
                int colon = trimmed.indexOf(':');
                if (colon < 1 || colon == trimmed.length() - 1) {
                    throw new IllegalStateException("ATLAS_COMMAND_SIGNING_KEYS entries must be keyId:base64secret");
                }
                byte[] secret = Base64.getDecoder().decode(trimmed.substring(colon + 1));
                if (secret.length < 32) {
                    throw new IllegalStateException(
                            "Command signing key " + trimmed.substring(0, colon) + " is shorter than 32 bytes");
                }
                keys.put(trimmed.substring(0, colon), secret);
            }
        }
        return new CommandSignature(Map.copyOf(keys));
    }

    boolean enabled() {
        return !keys.isEmpty();
    }

    Set<String> keyIds() {
        return keys.keySet();
    }

    /** Null when the record is acceptable; otherwise the quarantine reason. */
    String verify(ConsumerRecord<String, String> record) {
        if (!enabled()) {
            return null;
        }
        Header header = record.headers().lastHeader(HEADER);
        if (header == null) {
            return "UNSIGNED_COMMAND";
        }
        String value = new String(header.value(), StandardCharsets.UTF_8);
        if (!value.startsWith("v1=") || value.indexOf(':') < 4) {
            return "INVALID_SIGNATURE";
        }
        String keyId = value.substring(3, value.indexOf(':'));
        byte[] secret = keys.get(keyId);
        if (secret == null) {
            return "UNKNOWN_SIGNING_KEY";
        }
        byte[] given;
        try {
            given = Base64.getDecoder().decode(value.substring(value.indexOf(':') + 1));
        } catch (IllegalArgumentException notBase64) {
            return "INVALID_SIGNATURE";
        }
        byte[] expected = sign(secret, record.key(), record.value());
        return MessageDigest.isEqual(expected, given) ? null : "INVALID_SIGNATURE";
    }

    static byte[] sign(byte[] secret, String key, String value) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret, "HmacSHA256"));
            return mac.doFinal(
                    ((key == null ? "" : key) + "\n" + (value == null ? "" : value)).getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException | InvalidKeyException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    static String header(String keyId, byte[] secret, String key, String value) {
        return "v1=" + keyId + ":" + Base64.getEncoder().encodeToString(sign(secret, key, value));
    }
}
