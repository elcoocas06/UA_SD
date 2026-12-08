FROM node:20-slim
WORKDIR /app
COPY package*.json ./
RUN npm install --omit=dev
COPY API_Central.js ./
CMD [ "npm", "start" ]