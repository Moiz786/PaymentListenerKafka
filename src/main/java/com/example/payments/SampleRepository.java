package com.example.payments;

import org.springframework.data.jpa.repository.JpaRepository;

interface SampleRepository extends JpaRepository<SampleTransaction, String> {
}
