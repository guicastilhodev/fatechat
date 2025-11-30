// src/controllers/chatController.js
const { saveMessage, getRecentMessages } = require('../../utils/redisUtils');
const sequelize = require('../database/connection');
const ChatRoom = require('../models/ChatRoom');
const { getMessage, getRoomName } = require('../repos/chatRoom');

// Constantes para configuração
const HTTP_STATUS = {
  OK: 200,
  CREATED: 201,
  BAD_REQUEST: 400,
  NOT_FOUND: 404,
  CONFLICT: 409,
  INTERNAL_SERVER_ERROR: 500
};

// Mensagens de erro padronizadas
const ERROR_MESSAGES = {
  MISSING_ROOM_NAME: 'Nome da sala é obrigatório',
  ROOM_NOT_FOUND: 'Sala de chat não encontrada',
  ROOM_ALREADY_EXISTS: 'Sala com este nome já existe',
  INVALID_ROOM_ID: 'ID da sala inválido',
  INTERNAL_ERROR: 'Erro interno do servidor',
  NO_MESSAGES_FOUND: 'Nenhuma mensagem encontrada para esta sala',
  INVALID_ROOM_NAME: 'Nome da sala deve ter entre 3 e 50 caracteres'
};

// Mensagens de sucesso
const SUCCESS_MESSAGES = {
  ROOM_CREATED: 'Sala de chat criada com sucesso',
  ROOMS_RETRIEVED: 'Salas de chat recuperadas com sucesso',
  MESSAGES_RETRIEVED: 'Mensagens recuperadas com sucesso'
};

// Validadores
const validateRoomName = (name) => {
  if (!name || typeof name !== 'string') {
    return false;
  }
  const trimmedName = name.trim();
  return trimmedName.length >= 3 && trimmedName.length <= 50;
};

const validateRoomId = (id) => {
  const numericId = parseInt(id);
  return !isNaN(numericId) && numericId > 0;
};

// Funções auxiliares
const createSuccessResponse = (message, data = null) => {
  const response = {
    success: true,
    message
  };
  
  if (data !== null) {
    response.data = data;
  }
  
  return response;
};

const createErrorResponse = (message) => {
  return {
    success: false,
    error: message
  };
};

const sanitizeRoomName = (name) => {
  return name.trim().toLowerCase().replace(/\s+/g, ' ');
};

const formatChatRoom = (chatRoom) => {
  return {
    id: chatRoom.id,
    name: chatRoom.name,
    createdAt: chatRoom.createdAt,
    updatedAt: chatRoom.updatedAt
  };
};

const formatMessage = (message) => {
  return {
    id: message.id,
    content: message.content,
    userId: message.userId,
    userName: message.userName,
    timestamp: message.timestamp,
    roomId: message.roomId
  };
};

const createChatRoom = async (req, res) => {
  try {
    const { name } = req.body;

    if (!validateRoomName(name)) {
      return res.status(HTTP_STATUS.BAD_REQUEST).json(
        createErrorResponse(
          !name ? ERROR_MESSAGES.MISSING_ROOM_NAME : ERROR_MESSAGES.INVALID_ROOM_NAME
        )
      );
    }

    const sanitizedName = sanitizeRoomName(name);

    const existingRoom = await ChatRoom.findOne({ 
      where: { name: sanitizedName } 
    });

    if (existingRoom) {
      return res.status(HTTP_STATUS.CONFLICT).json(
        createErrorResponse(ERROR_MESSAGES.ROOM_ALREADY_EXISTS)
      );
    }

    const chatRoom = await ChatRoom.create({ name: sanitizedName });
    const formattedRoom = formatChatRoom(chatRoom);

    console.log(`Nova sala criada: ${sanitizedName} (ID: ${chatRoom.id})`);

    return res.status(HTTP_STATUS.CREATED).json(
      createSuccessResponse(SUCCESS_MESSAGES.ROOM_CREATED, formattedRoom)
    );

  } catch (error) {
    console.error('Erro ao criar sala de chat:', error);
    return res.status(HTTP_STATUS.INTERNAL_SERVER_ERROR).json(
      createErrorResponse(ERROR_MESSAGES.INTERNAL_ERROR)
    );
  }
};

const listChatRooms = async (req, res) => {
  try {
    const chatRooms = await ChatRoom.findAll({
      order: [['createdAt', 'DESC']]
    });

    const formattedRooms = chatRooms.map(room => formatChatRoom(room));

    console.log(`Recuperadas ${chatRooms.length} salas de chat`);

    return res.status(HTTP_STATUS.OK).json(
      createSuccessResponse(SUCCESS_MESSAGES.ROOMS_RETRIEVED, {
        rooms: formattedRooms,
        total: chatRooms.length
      })
    );

  } catch (error) {
    console.error('Erro ao listar salas de chat:', error);
    return res.status(HTTP_STATUS.INTERNAL_SERVER_ERROR).json(
      createErrorResponse(ERROR_MESSAGES.INTERNAL_ERROR)
    );
  }
};

const getChatMessages = async (req, res) => {
  try {
    const { id } = req.params;

    if (!validateRoomId(id)) {
      return res.status(HTTP_STATUS.BAD_REQUEST).json(
        createErrorResponse(ERROR_MESSAGES.INVALID_ROOM_ID)
      );
    }

    const room = await ChatRoom.findByPk(id);
    if (!room) {
      return res.status(HTTP_STATUS.NOT_FOUND).json(
        createErrorResponse(ERROR_MESSAGES.ROOM_NOT_FOUND)
      );
    }

    const roomName = await getRoomName(id);
    if (!roomName) {
      return res.status(HTTP_STATUS.NOT_FOUND).json(
        createErrorResponse(ERROR_MESSAGES.ROOM_NOT_FOUND)
      );
    }

    const messages = await getMessage(roomName);
    const formattedMessages = Array.isArray(messages) 
      ? messages.map(msg => formatMessage(msg))
      : [];

    console.log(`Mensagens recuperadas - Sala: ${roomName}, Total: ${formattedMessages.length}`);

    return res.status(HTTP_STATUS.OK).json(
      createSuccessResponse(SUCCESS_MESSAGES.MESSAGES_RETRIEVED, {
        messages: formattedMessages,
        roomName,
        roomId: parseInt(id),
        total: formattedMessages.length
      })
    );

  } catch (error) {
    console.error('Erro ao recuperar mensagens do chat:', error);
    return res.status(HTTP_STATUS.INTERNAL_SERVER_ERROR).json(
      createErrorResponse(ERROR_MESSAGES.INTERNAL_ERROR)
    );
  }
};

module.exports = { 
  createChatRoom, 
  listChatRooms, 
  getChatMessages,
  validateRoomName,
  validateRoomId,
  sanitizeRoomName,
  formatChatRoom,
  formatMessage
};
