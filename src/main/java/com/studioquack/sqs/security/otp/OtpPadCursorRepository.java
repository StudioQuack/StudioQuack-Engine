package com.studioquack.sqs.security.otp;

import org.springframework.data.jpa.repository.JpaRepository;

/** Cursor rows for on-disk one-time pads. */
public interface OtpPadCursorRepository extends JpaRepository<OtpPadCursorEntity, OtpPadCursorEntity.Key> {
}
