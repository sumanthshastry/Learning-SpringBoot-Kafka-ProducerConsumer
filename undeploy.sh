#!/bin/bash

set -e

echo "🗑️  Undeploying from Kubernetes (Colima)..."

# Colors for output
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Delete application
echo -e "${BLUE}Deleting Spring Boot application...${NC}"
kubectl delete -f k8s/app-deployment.yaml --ignore-not-found=true
echo -e "${GREEN}✓ Application deleted${NC}"

# Delete Kafka
echo -e "${BLUE}Deleting Kafka brokers...${NC}"
kubectl delete -f k8s/kafka.yaml --ignore-not-found=true
echo -e "${GREEN}✓ Kafka brokers deleted${NC}"

# Delete Zookeeper
echo -e "${BLUE}Deleting Zookeeper...${NC}"
kubectl delete -f k8s/zookeeper.yaml --ignore-not-found=true
echo -e "${GREEN}✓ Zookeeper deleted${NC}"

# Delete PVCs
echo -e "${BLUE}Deleting Persistent Volume Claims...${NC}"
kubectl delete pvc --all -n kafka-app --ignore-not-found=true
echo -e "${GREEN}✓ PVCs deleted${NC}"

# Delete namespace
echo -e "${BLUE}Deleting namespace...${NC}"
kubectl delete -f k8s/namespace.yaml --ignore-not-found=true
echo -e "${GREEN}✓ Namespace deleted${NC}"

echo ""
echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}✅ Undeployment completed successfully!${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""

