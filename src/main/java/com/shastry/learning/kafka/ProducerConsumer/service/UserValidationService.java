package com.shastry.learning.kafka.ProducerConsumer.service;

import com.shastry.learning.kafka.ProducerConsumer.exception.BusinessValidationException;
import com.shastry.learning.kafka.ProducerConsumer.models.User;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Optional: Service for complex business validation
 * 
 * Use this ONLY if you have complex validation rules that can't be
 * expressed with Bean Validation annotations.
 * 
 * Examples:
 * - Cross-field validation
 * - Database checks (unique email, user exists, etc.)
 * - Business rules (age restrictions, credit checks, etc.)
 * - External API validations
 */
@Service
public class UserValidationService {

    private static final Logger log = LoggerFactory.getLogger(UserValidationService.class);

    /**
     * Validate complex business rules
     * 
     * @param user User to validate
     * @throws BusinessValidationException if validation fails
     */
    public void validateBusinessRules(User user) {
        log.debug("Validating business rules for user: {}", user.getId());
        
        // Example 1: Cross-field validation
        // if (user.getAge() != null && user.getBirthDate() != null) {
        //     int calculatedAge = calculateAge(user.getBirthDate());
        //     if (calculatedAge != user.getAge()) {
        //         throw new BusinessValidationException("Age doesn't match birth date");
        //     }
        // }
        
        // Example 2: Database check
        // if (userRepository.existsByEmail(user.getEmail())) {
        //     throw new BusinessValidationException("Email already exists");
        // }
        
        // Example 3: Business rule
        // if (user.getAccountType().equals("PREMIUM") && user.getAge() < 18) {
        //     throw new BusinessValidationException("Premium accounts require age 18+");
        // }
        
        log.debug("Business rules validation passed for user: {}", user.getId());
    }
}

