const redis = require('redis');
const { redisConfig } = require('../config');

const REDIS_KEYS = {
  ROOM_MESSAGES: 'room_name_',
  ONLINE_MEMBERS: '_online_members'
};

const ERROR_MESSAGES = {
  CONNECTION_FAILED: 'Falha na conexão com Redis',
  SAVE_FAILED: 'Falha ao salvar no Redis',
  RETRIEVE_FAILED: 'Falha ao recuperar do Redis',
  DELETE_FAILED: 'Falha ao deletar do Redis'
};

class RedisManager {
  constructor() {
    this.client = null;
    this.isConnected = false;
    this.initialize();
  }

  async initialize() {
    try {
      this.client = redis.createClient(redisConfig);
      
      this.client.on('error', (err) => {
        console.error('Erro no cliente Redis:', err);
        this.isConnected = false;
      });

      this.client.on('connect', () => {
        console.log('Conectando ao Redis...');
      });

      this.client.on('ready', () => {
        console.log('Redis conectado e pronto');
        this.isConnected = true;
      });

      await this.client.connect();
      this.setupShutdownHandlers();
      
    } catch (error) {
      console.error('Erro na inicialização do Redis:', error);
      process.exit(1);
    }
  }

  setupShutdownHandlers() {
    const shutdown = async (signal) => {
      console.log(`Sinal ${signal} recebido, desconectando do Redis...`);
      try {
        await this.client.quit();
        console.log('Desconectado do Redis');
      } catch (error) {
        console.error('Erro ao desconectar do Redis:', error);
      }
    };

    process.on('SIGINT', shutdown);
    process.on('SIGTERM', shutdown);
  }

  generateRoomKey(roomName) {
    return `${REDIS_KEYS.ROOM_MESSAGES}${roomName}`;
  }

  generateOnlineKey(roomName) {
    return `${roomName}${REDIS_KEYS.ONLINE_MEMBERS}`;
  }

  async ensureConnection() {
    if (!this.isConnected) {
      throw new Error(ERROR_MESSAGES.CONNECTION_FAILED);
    }
  }
}

const redisManager = new RedisManager();

const saveMessage = async (roomName, message) => {
  try {
    await redisManager.ensureConnection();
    const key = redisManager.generateRoomKey(roomName);
    const messageStr = JSON.stringify({
      ...message,
      timestamp: new Date().toISOString()
    });

    const result = await redisManager.client.lPush(key, messageStr);
    console.log(`Mensagem salva na sala ${roomName}: ${result > 0 ? 'sucesso' : 'falha'}`);
    return result > 0;

  } catch (error) {
    console.error('Erro ao salvar mensagem:', error);
    return false;
  }
};

const cacheRecentMessages = async (roomName, messages) => {
  try {
    await redisManager.ensureConnection();
    const key = redisManager.generateRoomKey(roomName);
    
    const pipeline = redisManager.client.multi();
    messages.forEach(message => {
      pipeline.rPush(key, JSON.stringify(message));
    });
    
    await pipeline.exec();
    console.log(`${messages.length} mensagens cacheadas para sala ${roomName}`);
    return true;

  } catch (error) {
    console.error('Erro ao cachear mensagens:', error);
    return false;
  }
};

const getRecentMessages = async (roomName, count = 50) => {
  try {
    await redisManager.ensureConnection();
    const key = redisManager.generateRoomKey(roomName);
    
    const listLength = await redisManager.client.lLen(key);
    if (listLength === 0) {
      console.log(`Nenhuma mensagem encontrada para sala ${roomName}`);
      return [];
    }

    const limit = Math.min(listLength - 1, count - 1);
    const messages = await redisManager.client.lRange(key, 0, limit);
    
    const parsedMessages = messages.map(msg => {
      try {
        return JSON.parse(msg);
      } catch (error) {
        console.warn('Erro ao fazer parse da mensagem:', error);
        return null;
      }
    }).filter(msg => msg !== null);

    console.log(`${parsedMessages.length} mensagens recuperadas da sala ${roomName}`);
    return parsedMessages;

  } catch (error) {
    console.error('Erro ao recuperar mensagens:', error);
    return [];
  }
};

const setUserActive = async (socketId, roomName, userMail) => {
  try {
    await redisManager.ensureConnection();
    
    await redisManager.client.hSet(socketId, {
      roomName,
      userMail,
      connectedAt: new Date().toISOString()
    });

    await addOnlineUser(roomName, userMail);
    console.log(`Usuário ${userMail} ativo na sala ${roomName}`);
    return true;

  } catch (error) {
    console.error('Erro ao definir usuário como ativo:', error);
    return false;
  }
};

const setUserOffline = async (socketId) => {
  try {
    await redisManager.ensureConnection();
    
    const userData = await redisManager.client.hGetAll(socketId);
    const { roomName, userMail } = userData;

    if (!roomName || !userMail) {
      console.warn(`Dados de usuário não encontrados para socket ${socketId}`);
      return null;
    }

    await removeOnlineUser(roomName, userMail);
    await redisManager.client.del(socketId);
    
    console.log(`Usuário ${userMail} desconectado da sala ${roomName}`);
    return { userMail, roomName };

  } catch (error) {
    console.error('Erro ao definir usuário como offline:', error);
    return null;
  }
};

const getOnlineUsers = async (roomName) => {
  try {
    await redisManager.ensureConnection();
    const key = redisManager.generateOnlineKey(roomName);
    
    const members = await redisManager.client.sMembers(key);
    console.log(`${members.length} usuários online na sala ${roomName}`);
    return members;

  } catch (error) {
    console.error('Erro ao recuperar usuários online:', error);
    return [];
  }
};

const addOnlineUser = async (roomName, userMail) => {
  try {
    await redisManager.ensureConnection();
    const key = redisManager.generateOnlineKey(roomName);
    
    const result = await redisManager.client.sAdd(key, userMail);
    return result > 0;

  } catch (error) {
    console.error('Erro ao adicionar usuário online:', error);
    return false;
  }
};

const removeOnlineUser = async (roomName, userMail) => {
  try {
    await redisManager.ensureConnection();
    const key = redisManager.generateOnlineKey(roomName);
    
    const result = await redisManager.client.sRem(key, userMail);
    return result > 0;

  } catch (error) {
    console.error('Erro ao remover usuário online:', error);
    return false;
  }
};

const getConnectionStatus = () => {
  return {
    isConnected: redisManager.isConnected,
    client: redisManager.client?.isReady || false
  };
};

module.exports = { 
  saveMessage,
  saveMessageToRedis: saveMessage,
  getRecentMessages, 
  cacheRecentMessages, 
  getOnlineUsers, 
  setUserActive, 
  setUserOffline,
  addOnlineUser,
  removeOnlineUser,
  getConnectionStatus
};
