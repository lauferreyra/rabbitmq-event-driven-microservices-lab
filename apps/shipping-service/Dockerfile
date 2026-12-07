FROM node:22-alpine
WORKDIR /app
COPY apps/shipping-service/package*.json ./
RUN npm install
COPY apps/shipping-service/src ./src
COPY shared/*.js ./src/
CMD ["npm", "start"]
