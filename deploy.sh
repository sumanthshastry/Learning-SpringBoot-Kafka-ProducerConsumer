#!/bin/bash

set -e

echo "🚀 Starting deployment to Kubernetes (Colima)..."

# Colors for output
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Check if Colima is running
echo -e "${BLUE}Checking Colima status...${NC}"
if ! colima status &> /dev/null; then
    echo -e "${YELLOW}Colima is not running. Starting Colima with Kubernetes...${NC}"
    colima start --kubernetes
else
    echo -e "${GREEN}✓ Colima is running${NC}"
fi

# Check if kubectl is configured
echo -e "${BLUE}Checking kubectl configuration...${NC}"
if ! kubectl cluster-info &> /dev/null; then
    echo -e "${YELLOW}kubectl is not properly configured${NC}"
    exit 1
fi
echo -e "${GREEN}✓ kubectl is configured${NC}"

# Build the Docker image
echo -e "${BLUE}Building Docker image...${NC}"
docker build -t kafka-producer-consumer:latest .
echo -e "${GREEN}✓ Docker image built${NC}"

# Create namespace
echo -e "${BLUE}Creating namespace...${NC}"
kubectl apply -f k8s/namespace.yaml
echo -e "${GREEN}✓ Namespace created${NC}"

# Deploy Zookeeper
echo -e "${BLUE}Deploying Zookeeper...${NC}"
kubectl apply -f k8s/zookeeper.yaml
echo -e "${GREEN}✓ Zookeeper deployed${NC}"

# Wait for Zookeeper to be ready
echo -e "${YELLOW}Waiting for Zookeeper to be ready...${NC}"
kubectl wait --for=condition=ready pod -l app=zookeeper -n kafka-app --timeout=180s
echo -e "${GREEN}✓ Zookeeper is ready${NC}"

# Deploy Kafka
echo -e "${BLUE}Deploying Kafka brokers...${NC}"
kubectl apply -f k8s/kafka.yaml
echo -e "${GREEN}✓ Kafka brokers deployed${NC}"

# Wait for Kafka to be ready
echo -e "${YELLOW}Waiting for Kafka brokers to be ready (this may take a few minutes)...${NC}"
kubectl wait --for=condition=ready pod -l app=kafka -n kafka-app --timeout=300s
echo -e "${GREEN}✓ Kafka brokers are ready${NC}"

# Deploy Application
echo -e "${BLUE}Deploying Spring Boot application...${NC}"
kubectl apply -f k8s/app-deployment.yaml
echo -e "${GREEN}✓ Application deployed${NC}"

# Wait for application to be ready
echo -e "${YELLOW}Waiting for application to be ready...${NC}"
kubectl wait --for=condition=ready pod -l app=kafka-producer-consumer -n kafka-app --timeout=180s
echo -e "${GREEN}✓ Application is ready${NC}"

echo ""
echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}🎉 Deployment completed successfully!${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""
echo -e "${BLUE}Useful commands:${NC}"
echo -e "  View pods: ${YELLOW}kubectl get pods -n kafka-app${NC}"
echo -e "  View services: ${YELLOW}kubectl get svc -n kafka-app${NC}"
echo -e "  View logs: ${YELLOW}kubectl logs -f -l app=kafka-producer-consumer -n kafka-app${NC}"
echo -e "  Access app: ${YELLOW}http://localhost:30081/actuator/health${NC}"
echo ""
echo -e "${BLUE}To test Kafka:${NC}"
echo -e "  1. Port-forward to the app: ${YELLOW}kubectl port-forward svc/kafka-producer-consumer 8080:8080 -n kafka-app${NC}"
echo -e "  2. Access the application endpoints at localhost:8080"
echo ""

