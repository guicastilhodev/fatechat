const { Kafka } = require('kafkajs');
const { kafkaConfig } = require('../../config');

const PRODUCER_CONFIG = {
  CLIENT_ID: 'turbo-chat-producer',
  MAX_IN_FLIGHT_REQUESTS: 1,
  IDEMPOTENT: true,
  TRANSACTION_TIMEOUT: 30000,
  RETRY_CONFIG: {
    retries: 3,
    initialRetryTime: 300,
    maxRetryTime: 30000
  },
  CONNECTION_TIMEOUT: 10000,
  REQUEST_TIMEOUT: 30000
};

const ERROR_MESSAGES = {
  CONNECTION_FAILED: 'Falha na conexão com Kafka',
  SEND_FAILED: 'Falha ao enviar mensagem',
  INVALID_MESSAGE: 'Mensagem inválida',
  INVALID_TOPIC: 'Tópico inválido',
  SERIALIZATION_FAILED: 'Falha na serialização da mensagem',
  SHUTDOWN_FAILED: 'Falha durante o desligamento do producer'
};

class KafkaProducerManager {
  constructor() {
    this.kafka = null;
    this.producer = null;
    this.isConnected = false;
    this.shutdownHandlersRegistered = false;
    this.initialize();
  }

  initialize() {
    try {
      const brokers = Array.isArray(kafkaConfig.host) 
        ? kafkaConfig.host 
        : [kafkaConfig.host];

      this.kafka = new Kafka({
        clientId: PRODUCER_CONFIG.CLIENT_ID,
        brokers,
        retry: PRODUCER_CONFIG.RETRY_CONFIG,
        connectionTimeout: PRODUCER_CONFIG.CONNECTION_TIMEOUT,
        requestTimeout: PRODUCER_CONFIG.REQUEST_TIMEOUT
      });

      this.producer = this.kafka.producer({
        maxInFlightRequests: PRODUCER_CONFIG.MAX_IN_FLIGHT_REQUESTS,
        idempotent: PRODUCER_CONFIG.IDEMPOTENT,
        transactionTimeout: PRODUCER_CONFIG.TRANSACTION_TIMEOUT
      });

      this.setupShutdownHandlers();
    } catch (error) {
      console.error('Erro na inicialização do Kafka Producer:', error);
      throw error;
    }
  }

  async connect() {
    if (this.isConnected) {
      return;
    }

    try {
      await this.producer.connect();
      this.isConnected = true;
      console.log('Kafka Producer conectado com sucesso');
    } catch (error) {
      console.error('Erro ao conectar Producer:', error);
      throw new Error(ERROR_MESSAGES.CONNECTION_FAILED);
    }
  }

  validateMessage(message) {
    if (!message || typeof message !== 'object') {
      return false;
    }

    const requiredFields = ['messageText', 'userMail', 'roomName'];
    return requiredFields.every(field => 
      message.hasOwnProperty(field) && 
      typeof message[field] === 'string' && 
      message[field].trim().length > 0
    );
  }

  validateTopic(topic) {
    return topic && 
           typeof topic === 'string' && 
           topic.trim().length > 0 &&
           Object.values(kafkaConfig.topic).includes(topic);
  }

  serializeMessage(message) {
    try {
      const enrichedMessage = {
        ...message,
        timestamp: message.timestamp || new Date().toISOString(),
        id: `${Date.now()}-${Math.random().toString(36).substr(2, 9)}`
      };

      return JSON.stringify(enrichedMessage);
    } catch (error) {
      console.error('Erro na serialização:', error);
      throw new Error(ERROR_MESSAGES.SERIALIZATION_FAILED);
    }
  }

  async sendMessage(message, topic) {
    try {
      if (!this.validateMessage(message)) {
        throw new Error(ERROR_MESSAGES.INVALID_MESSAGE);
      }

      if (!this.validateTopic(topic)) {
        throw new Error(ERROR_MESSAGES.INVALID_TOPIC);
      }

      await this.connect();

      const serializedMessage = this.serializeMessage(message);
      
      const result = await this.producer.send({
        topic,
        messages: [{
          key: message.roomName,
          value: serializedMessage,
          timestamp: Date.now()
        }]
      });

      console.log(`Mensagem enviada com sucesso - Tópico: ${topic}, Sala: ${message.roomName}`);
      return result;

    } catch (error) {
      console.error('Erro ao enviar mensagem:', error);
      throw new Error(`${ERROR_MESSAGES.SEND_FAILED}: ${error.message}`);
    }
  }

  async disconnect() {
    if (!this.isConnected) {
      return;
    }

    try {
      await this.producer.disconnect();
      this.isConnected = false;
      console.log('Kafka Producer desconectado com sucesso');
    } catch (error) {
      console.error('Erro ao desconectar Producer:', error);
      throw new Error(ERROR_MESSAGES.SHUTDOWN_FAILED);
    }
  }

  setupShutdownHandlers() {
    if (this.shutdownHandlersRegistered) {
      return;
    }

    const handleShutdown = async (signal) => {
      console.log(`Sinal ${signal} recebido, desligando Kafka producer...`);
      
      try {
        await this.disconnect();
        process.exit(0);
      } catch (error) {
        console.error('Erro durante desligamento:', error);
        process.exit(1);
      }
    };

    process.on('SIGINT', handleShutdown);
    process.on('SIGTERM', handleShutdown);
    process.on('uncaughtException', async (error) => {
      console.error('Exceção não capturada no producer:', error);
      await handleShutdown('uncaughtException');
    });

    this.shutdownHandlersRegistered = true;
  }
}

const producerManager = new KafkaProducerManager();

const produce = async (message, topic) => {
  try {
    return await producerManager.sendMessage(message, topic);
  } catch (error) {
    console.error('Erro na produção da mensagem:', error);
    throw error;
  }
};

const getProducerStatus = () => {
  return {
    isConnected: producerManager.isConnected,
    clientId: PRODUCER_CONFIG.CLIENT_ID
  };
};

const forceDisconnect = async () => {
  try {
    await producerManager.disconnect();
  } catch (error) {
    console.error('Erro ao forçar desconexão:', error);
    throw error;
  }
};

module.exports = {
  produce,
  getProducerStatus,
  forceDisconnect,
  PRODUCER_CONFIG
};