package com.studioquack.sqs.security.otp;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;
import jakarta.persistence.EmbeddedId;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;

import java.io.Serializable;
import java.time.OffsetDateTime;
import java.util.Objects;

/**
 * Cursor row for one pad direction. The pad file itself stays on disk.
 */
@Entity
@Table(name = "otp_pad_cursor")
public class OtpPadCursorEntity {

    @EmbeddedId
    private Key id;

    @Column(name = "scope", length = 32, nullable = false)
    private String scope;

    @Column(name = "api_key_id", length = 64)
    private String apiKeyId;

    @Column(name = "total_bytes", nullable = false)
    private long totalBytes;

    @Column(name = "next_offset_bytes", nullable = false)
    private long nextOffsetBytes;

    @Column(name = "replay_bitmap_b64", length = 8192)
    private String replayBitmapB64;

    @Column(name = "status", length = 32, nullable = false)
    private String status;

    @Column(name = "updated_at", nullable = false)
    private OffsetDateTime updatedAt;

    public Key getId() {
        return id;
    }

    public void setId(Key id) {
        this.id = id;
    }

    public String getScope() {
        return scope;
    }

    public void setScope(String scope) {
        this.scope = scope;
    }

    public String getApiKeyId() {
        return apiKeyId;
    }

    public void setApiKeyId(String apiKeyId) {
        this.apiKeyId = apiKeyId;
    }

    public long getTotalBytes() {
        return totalBytes;
    }

    public void setTotalBytes(long totalBytes) {
        this.totalBytes = totalBytes;
    }

    public long getNextOffsetBytes() {
        return nextOffsetBytes;
    }

    public void setNextOffsetBytes(long nextOffsetBytes) {
        this.nextOffsetBytes = nextOffsetBytes;
    }

    public String getReplayBitmapB64() {
        return replayBitmapB64;
    }

    public void setReplayBitmapB64(String replayBitmapB64) {
        this.replayBitmapB64 = replayBitmapB64;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public OffsetDateTime getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(OffsetDateTime updatedAt) {
        this.updatedAt = updatedAt;
    }

    @Embeddable
    public static class Key implements Serializable {
        @Column(name = "pad_id", length = 64, nullable = false)
        private String padId;

        @Column(name = "direction", length = 32, nullable = false)
        private String direction;

        public Key() {
        }

        public Key(String padId, String direction) {
            this.padId = padId;
            this.direction = direction;
        }

        public String getPadId() {
            return padId;
        }

        public String getDirection() {
            return direction;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof Key key)) {
                return false;
            }
            return Objects.equals(padId, key.padId) && Objects.equals(direction, key.direction);
        }

        @Override
        public int hashCode() {
            return Objects.hash(padId, direction);
        }
    }
}
