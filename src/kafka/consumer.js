const { Kafka } = require('kafkajs');
const { kafkaConfig } = require('../../config');
const { saveMessage } = require('../repos/chatRoom');

const CONSUMER_CONFIG = {
  CLIENT_ID: 'turbo-chat-consumer',
  GROUP_ID: 'chat-consumer-group',
  SESSION_TIMEOUT: 30000,
  HEARTBEAT_INTERVAL: 3000,
  MAX_BYTES_PER_PARTITION: 1048576,
  MIN_BYTES: 1,
  MAX_WAIT_TIME: 5000
};

const ERROR_MESSAGES = {
  CONNECTION_FAILED: 'Falha na conexão com Kafka',
  SUBSCRIPTION_FAILED: 'Falha na inscrição dos tópicos',
  MESSAGE_PROCESSING_FAILED: 'Falha no processamento da mensagem',
  INVALID_MESSAGE_FORMAT: 'Formato de mensagem inválido',
  SAVE_MESSAGE_FAILED: 'Falha ao salvar mensagem no banco',
  SHUTDOWN_FAILED: 'Falha durante o desligamento do consumer'
};

const createKafkaClient = () => {
  const brokers = Array.isArray(kafkaConfig.host) 
    ? kafkaConfig.host 
    : [kafkaConfig.host];

  return new Kafka({
    clientId: CONSUMER_CONFIG.CLIENT_ID,
    brokers,
    retry: {
      retries: 3,
      initialRetryTime: 300,
      maxRetryTime: 30000
    },
    connectionTimeout: 10000,
    requestTimeout: 30000
  });
};

const createConsumer = (kafka) => {
  return kafka.consumer({
    groupId: CONSUMER_CONFIG.GROUP_ID,
    sessionTimeout: CONSUMER_CONFIG.SESSION_TIMEOUT,
    heartbeatInterval: CONSUMER_CONFIG.HEARTBEAT_INTERVAL,
    maxBytesPerPartition: CONSUMER_CONFIG.MAX_BYTES_PER_PARTITION,
    minBytes: CONSUMER_CONFIG.MIN_BYTES,
    maxWaitTimeInMs: CONSUMER_CONFIG.MAX_WAIT_TIME
  });
};

const validateMessage = (messageObj) => {
  const requiredFields = ['messageText', 'userMail', 'roomName'];
  
  if (!messageObj || typeof messageObj !== 'object') {
    return false;
  }

  return requiredFields.every(field => 
    messageObj.hasOwnProperty(field) && 
    typeof messageObj[field] === 'string' && 
    messageObj[field].trim().length > 0
  );
};

const parseMessage = (messageValue) => {
  try {
    const parsed = JSON.parse(messageValue.toString());
    
    if (!validateMessage(parsed)) {
      throw new Error(ERROR_MESSAGES.INVALID_MESSAGE_FORMAT);
    }

    return {
      ...parsed,
      isEvent: Boolean(parsed.isEvent),
      timestamp: parsed.timestamp || new Date().toISOString()
    };
  } catch (error) {
    console.error('Erro ao fazer parse da mensagem:', error);
    throw error;
  }
};

const saveMessageToDatabase = async (messageObj) => {
  try {
    await saveMessage(
      messageObj.messageText,
      messageObj.userMail,
      messageObj.isEvent,
      messageObj.roomName
    );
    console.log(`Mensagem salva no banco - Sala: ${messageObj.roomName}, Usuário: ${messageObj.userMail}`);
  } catch (error) {
    console.error('Erro ao salvar mensagem:', error);
    throw new Error(ERROR_MESSAGES.SAVE_MESSAGE_FAILED);
  }
};

const emitMessageToRoom = (io, messageObj) => {
  try {
    io.to(messageObj.roomName).emit('receiveMessage', messageObj);
    console.log(`Mensagem emitida para sala ${messageObj.roomName}`);
  } catch (error) {
    console.error('Erro ao emitir mensagem:', error);
  }
};

const processMessage = async (io, topic, message) => {
  try {
    const messageObj = parseMessage(message.value);
    
    console.log(`Mensagem recebida - Tópico: ${topic}, Sala: ${messageObj.roomName}`);

    const allowedTopics = [kafkaConfig.topic.CHAT_MESSAGES, kafkaConfig.topic.CHAT_EVENTS];
    if (!allowedTopics.includes(topic)) {
      console.warn(`Tópico não permitido: ${topic}`);
      return;
    }

    await saveMessageToDatabase(messageObj);
    emitMessageToRoom(io, messageObj);

  } catch (error) {
    console.error('Erro no processamento da mensagem:', error);
  }
};

const subscribeToTopics = async (consumer) => {
  try {
    const topics = [
      { topic: kafkaConfig.topic.CHAT_MESSAGES, fromBeginning: false },
      { topic: kafkaConfig.topic.CHAT_EVENTS, fromBeginning: false }
    ];

    for (const topicConfig of topics) {
      await consumer.subscribe(topicConfig);
      console.log(`Inscrito no tópico: ${topicConfig.topic}`);
    }
  } catch (error) {
    console.error('Erro na inscrição dos tópicos:', error);
    throw new Error(ERROR_MESSAGES.SUBSCRIPTION_FAILED);
  }
};

const setupShutdownHandlers = (consumer) => {
  const handleShutdown = async (signal) => {
    console.log(`Sinal ${signal} recebido, desligando Kafka consumer...`);
    
    try {
      await consumer.disconnect();
      console.log('Kafka consumer desconectado com sucesso');
      process.exit(0);
    } catch (error) {
      console.error('Erro durante desligamento:', error);
      process.exit(1);
    }
  };

  process.on('SIGINT', handleShutdown);
  process.on('SIGTERM', handleShutdown);
  process.on('uncaughtException', async (error) => {
    console.error('Exceção não capturada:', error);
    await handleShutdown('uncaughtException');
  });
};

const consume = async (io) => {
  let consumer;
  
  try {
    console.log('Inicializando Kafka Consumer...');
    
    const kafka = createKafkaClient();
    consumer = createConsumer(kafka);
    
    await consumer.connect();
    console.log('Conectado ao Kafka com sucesso');
    
    await subscribeToTopics(consumer);
    
    await consumer.run({
      eachMessage: async ({ topic, partition, message, heartbeat }) => {
        try {
          await processMessage(io, topic, message);
          await heartbeat();
        } catch (error) {
          console.error('Erro no processamento individual da mensagem:', error);
        }
      }
    });

    setupShutdownHandlers(consumer);
    console.log('Kafka Consumer inicializado e rodando');

  } catch (error) {
    console.error('Erro ao inicializar Kafka Consumer:', error);
    
    if (consumer) {
      try {
        await consumer.disconnect();
      } catch (disconnectError) {
        console.error('Erro ao desconectar consumer:', disconnectError);
      }
    }
    
    throw error;
  }
};

module.exports = { 
  consume,
  validateMessage,
  parseMessage,
  CONSUMER_CONFIG
};