FROM node:22-alpine
WORKDIR /app
COPY package.json ./
RUN npm install --omit=dev
COPY engine.js worker.js ./
CMD ["node","worker.js"]