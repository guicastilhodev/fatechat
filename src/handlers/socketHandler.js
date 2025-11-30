const { getRecentMessages, setUserActive, setUserOffline, getOnlineUsers } = require('../../utils/redisUtils');
const { saveMessage } = require('../repos/chatRoom');
const { verifyToken } = require('../../utils/jwtUtils');
const { produce } = require('../kafka/producer');
const { kafkaConfig } = require('../../config');

const SOCKET_EVENTS = {
  CONNECTION: 'connection',
  JOIN_ROOM: 'joinRoom',
  SEND_MESSAGE: 'sendMessage',
  GET_RECENT_MESSAGES: 'getRecentMessages',
  GET_ONLINE_USERS: 'getOnlineUsers',
  DISCONNECT: 'disconnect',
  RECEIVE_MESSAGE: 'receiveMessage',
  RECENT_MESSAGES: 'recentMessages',
  ONLINE_USERS: 'onlineUsers'
};

const ERROR_MESSAGES = {
  TOKEN_UNAUTHORIZED: 'Token não autorizado',
  VERIFICATION_FAILED: 'Falha na verificação do token',
  DISCONNECTION_ERROR: 'Erro ao processar desconexão do usuário',
  INVALID_ROOM_DATA: 'Dados da sala inválidos',
  MISSING_MESSAGE_DATA: 'Dados da mensagem ausentes'
};

const extractTokenFromHeader = (authHeader) => {
  if (!authHeader) return null;
  return authHeader.replace(/^BEARER\s+/i, '');
};

const validateRoomData = (data) => {
  return data && typeof data === 'object' && data.roomName && typeof data.roomName === 'string';
};

const validateMessageData = (data) => {
  return data && typeof data === 'object' && 
         data.roomName && typeof data.roomName === 'string' &&
         data.message && typeof data.message === 'string';
};

const authenticateUser = (socket) => {
  try {
    const authHeader = socket.handshake.headers.authorization;
    const token = extractTokenFromHeader(authHeader);
    
    if (!token) {
      throw new Error('Token ausente');
    }

    const decoded = verifyToken(token);
    return decoded.userMail;
  } catch (error) {
    console.error('Falha na autenticação:', error.message);
    socket.emit(SOCKET_EVENTS.RECEIVE_MESSAGE, ERROR_MESSAGES.TOKEN_UNAUTHORIZED);
    socket.disconnect(true);
    throw error;
  }
};

const createMessage = (roomName, messageText, userMail, isEvent = false) => ({
  roomName,
  messageText,
  userMail,
  isEvent,
  timestamp: new Date().toISOString()
});

const emitOnlineUsers = async (io, roomName) => {
  try {
    const users = await getOnlineUsers(roomName);
    console.log(`Usuários online na sala ${roomName}:`, users.length);
    
    io.to(roomName).emit(SOCKET_EVENTS.ONLINE_USERS, {
      roomName,
      users
    });
  } catch (error) {
    console.error('Erro ao emitir usuários online:', error);
  }
};

const handleJoinRoom = (socket, io, userMail) => {
  return async (data) => {
    try {
      if (!validateRoomData(data)) {
        socket.emit(SOCKET_EVENTS.RECEIVE_MESSAGE, ERROR_MESSAGES.INVALID_ROOM_DATA);
        return;
      }

      const { roomName } = data;
      console.log(`Usuário ${userMail} entrou na sala: ${roomName}`);
      
      socket.join(roomName);
      socket.emit(SOCKET_EVENTS.RECEIVE_MESSAGE, `Bem-vindo ${userMail} à sala ${roomName}`);
      
      await setUserActive(socket.id, roomName, userMail);

      const joinMessage = createMessage(roomName, `${userMail} entrou na sala`, userMail, true);
      await produce(joinMessage, kafkaConfig.topic.CHAT_EVENTS);
      
      await emitOnlineUsers(io, roomName);
    } catch (error) {
      console.error('Erro ao entrar na sala:', error);
      socket.emit(SOCKET_EVENTS.RECEIVE_MESSAGE, 'Erro ao entrar na sala');
    }
  };
};

const handleSendMessage = (userMail) => {
  return async (data) => {
    try {
      if (!validateMessageData(data)) {
        console.error('Dados de mensagem inválidos:', data);
        return;
      }

      const { roomName, message } = data;
      console.log(`Mensagem de ${userMail} na sala ${roomName}:`, message.substring(0, 50));
      
      const newMessage = createMessage(roomName, message, userMail, false);
      await produce(newMessage, kafkaConfig.topic.CHAT_MESSAGES);
    } catch (error) {
      console.error('Erro ao enviar mensagem:', error);
    }
  };
};

const handleGetRecentMessages = (socket) => {
  return async (data) => {
    try {
      if (!validateRoomData(data)) {
        socket.emit(SOCKET_EVENTS.RECEIVE_MESSAGE, ERROR_MESSAGES.INVALID_ROOM_DATA);
        return;
      }

      const { roomName, count = 50 } = data;
      const messages = await getRecentMessages(roomName, count);
      
      console.log(`Enviando ${messages.length} mensagens recentes da sala ${roomName}`);
      socket.emit(SOCKET_EVENTS.RECENT_MESSAGES, messages);
    } catch (error) {
      console.error('Erro ao buscar mensagens recentes:', error);
      socket.emit(SOCKET_EVENTS.RECENT_MESSAGES, []);
    }
  };
};

const handleGetOnlineUsers = (socket) => {
  return async (data) => {
    try {
      if (!validateRoomData(data)) {
        socket.emit(SOCKET_EVENTS.RECEIVE_MESSAGE, ERROR_MESSAGES.INVALID_ROOM_DATA);
        return;
      }

      const { roomName } = data;
      const users = await getOnlineUsers(roomName);
      
      console.log(`Enviando ${users.length} usuários online da sala ${roomName}`);
      socket.emit(SOCKET_EVENTS.ONLINE_USERS, {
        roomName,
        users
      });
    } catch (error) {
      console.error('Erro ao buscar usuários online:', error);
      socket.emit(SOCKET_EVENTS.ONLINE_USERS, { roomName: data.roomName, users: [] });
    }
  };
};

const handleDisconnect = (socket, io) => {
  return async () => {
    try {
      const userInfo = await setUserOffline(socket.id);
      
      if (userInfo && userInfo.userMail && userInfo.roomName) {
        const { userMail, roomName } = userInfo;
        console.log(`Usuário ${userMail} desconectado da sala ${roomName}`);

        const leaveMessage = createMessage(roomName, `${userMail} saiu da sala`, userMail, true);
        await produce(leaveMessage, kafkaConfig.topic.CHAT_MESSAGES);
        
        await emitOnlineUsers(io, roomName);
      }
    } catch (error) {
      console.error('Erro ao processar desconexão:', error);
    }
  };
};

const socketHandler = (io) => {
  io.on(SOCKET_EVENTS.CONNECTION, (socket) => {
    console.log('Nova conexão solicitada:', socket.id);
    
    let userMail;
    try {
      userMail = authenticateUser(socket);
      console.log('Usuário conectado:', userMail);
    } catch (error) {
      return;
    }

    socket.on(SOCKET_EVENTS.JOIN_ROOM, handleJoinRoom(socket, io, userMail));
    socket.on(SOCKET_EVENTS.SEND_MESSAGE, handleSendMessage(userMail));
    socket.on(SOCKET_EVENTS.GET_RECENT_MESSAGES, handleGetRecentMessages(socket));
    socket.on(SOCKET_EVENTS.GET_ONLINE_USERS, handleGetOnlineUsers(socket));
    socket.on(SOCKET_EVENTS.DISCONNECT, handleDisconnect(socket, io));
  });
};

module.exports = socketHandler;
  