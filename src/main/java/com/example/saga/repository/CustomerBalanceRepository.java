package com.example.saga.repository;

import com.example.saga.domain.CustomerBalance;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface CustomerBalanceRepository extends JpaRepository<CustomerBalance, String> {
}
