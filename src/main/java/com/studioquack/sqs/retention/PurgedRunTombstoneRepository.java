package com.studioquack.sqs.retention;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface PurgedRunTombstoneRepository extends JpaRepository<PurgedRunTombstoneEntity, String> {
}
