#!/bin/bash

BASE_URL="http://localhost:30081"

echo "========================================="
echo "Testing Kafka Producer/Consumer User API"
echo "========================================="
echo ""

echo "1. Testing Health Check..."
echo "-------------------------------------------"
curl -X GET "$BASE_URL/api/users/health" -s | jq '.'
echo -e "\n"

echo "2. Sending Single User..."
echo "-------------------------------------------"
curl -X POST "$BASE_URL/api/users" \
  -H "Content-Type: application/json" \
  -d '{"id":"101","name":"Alice Wonder","email":"alice@example.com","timestamp":1704196800000}' \
  -s | jq '.'
echo -e "\n"

echo "3. Sending Batch of Users..."
echo "-------------------------------------------"
curl -X POST "$BASE_URL/api/users/batch" \
  -H "Content-Type: application/json" \
  -d '[
    {"id":"201","name":"Bob Builder","email":"bob@example.com","timestamp":1704196800000},
    {"id":"202","name":"Charlie Brown","email":"charlie@example.com","timestamp":1704196900000},
    {"id":"203","name":"Diana Prince","email":"diana@example.com","timestamp":1704197000000}
  ]' \
  -s | jq '.'
echo -e "\n"

echo "========================================="
echo "✅ All tests completed!"
echo "========================================="
echo ""
echo "Check application logs to see consumed messages:"
echo "kubectl logs -f deployment/kafka-producer-consumer -n kafka-app"

