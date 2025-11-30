const User = require('../models/User');
const { generateToken } = require('../../utils/jwtUtils');
const bcrypt = require('bcryptjs');

const SALT_ROUNDS = 12;
const HTTP_STATUS = {
  OK: 200,
  CREATED: 201,
  BAD_REQUEST: 400,
  UNAUTHORIZED: 401,
  CONFLICT: 409,
  INTERNAL_SERVER_ERROR: 500
};

const ERROR_MESSAGES = {
  INVALID_CREDENTIALS: 'Credenciais inválidas',
  USER_EXISTS: 'Usuário já existe',
  MISSING_FIELDS: 'Email e senha são obrigatórios',
  INTERNAL_ERROR: 'Erro interno do servidor',
  INVALID_EMAIL: 'Email inválido',
  WEAK_PASSWORD: 'A senha deve ter pelo menos 6 caracteres'
};

// Validadores
const validateEmail = (email) => {
  const emailRegex = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
  return emailRegex.test(email);
};

const validatePassword = (password) => {
  return password && password.length >= 6;
};

const validateRegistrationInput = (email, password) => {
  const errors = [];
  
  if (!email || !password) {
    errors.push(ERROR_MESSAGES.MISSING_FIELDS);
  }
  
  if (email && !validateEmail(email)) {
    errors.push(ERROR_MESSAGES.INVALID_EMAIL);
  }
  
  if (password && !validatePassword(password)) {
    errors.push(ERROR_MESSAGES.WEAK_PASSWORD);
  }
  
  return errors;
};

const hashPassword = async (password) => {
  return await bcrypt.hash(password, SALT_ROUNDS);
};

const comparePassword = async (password, hashedPassword) => {
  return await bcrypt.compare(password, hashedPassword);
};

const createUserResponse = (user) => {
  const token = generateToken(user.id, user.email);
  return {
    success: true,
    message: 'Operação realizada com sucesso',
    data: {
      token,
      user: {
        id: user.id,
        email: user.email
      }
    }
  };
};

const createErrorResponse = (message, statusCode = HTTP_STATUS.INTERNAL_SERVER_ERROR) => {
  return {
    success: false,
    error: message
  };
};

const register = async (req, res) => {
  try {
    const { email, password } = req.body;
    
    const validationErrors = validateRegistrationInput(email, password);
    if (validationErrors.length > 0) {
      return res.status(HTTP_STATUS.BAD_REQUEST).json(
        createErrorResponse(validationErrors.join(', '))
      );
    }

    const existingUser = await User.findOne({ where: { email: email.toLowerCase() } });
    if (existingUser) {
      return res.status(HTTP_STATUS.CONFLICT).json(
        createErrorResponse(ERROR_MESSAGES.USER_EXISTS)
      );
    }

    const hashedPassword = await hashPassword(password);
    const user = await User.create({ 
      email: email.toLowerCase(), 
      password: hashedPassword 
    });

    const response = createUserResponse(user);
    return res.status(HTTP_STATUS.CREATED).json(response);

  } catch (error) {
    console.error('Erro no registro:', error);
    return res.status(HTTP_STATUS.INTERNAL_SERVER_ERROR).json(
      createErrorResponse(ERROR_MESSAGES.INTERNAL_ERROR)
    );
  }
};

const login = async (req, res) => {
  try {
    const { email, password } = req.body;

    if (!email || !password) {
      return res.status(HTTP_STATUS.BAD_REQUEST).json(
        createErrorResponse(ERROR_MESSAGES.MISSING_FIELDS)
      );
    }

    const user = await User.findOne({ where: { email: email.toLowerCase() } });
    if (!user) {
      return res.status(HTTP_STATUS.UNAUTHORIZED).json(
        createErrorResponse(ERROR_MESSAGES.INVALID_CREDENTIALS)
      );
    }

    // Verificar senha
    const isPasswordValid = await comparePassword(password, user.password);
    if (!isPasswordValid) {
      return res.status(HTTP_STATUS.UNAUTHORIZED).json(
        createErrorResponse(ERROR_MESSAGES.INVALID_CREDENTIALS)
      );
    }

    const response = createUserResponse(user);
    return res.status(HTTP_STATUS.OK).json(response);

  } catch (error) {
    console.error('Erro no login:', error);
    return res.status(HTTP_STATUS.INTERNAL_SERVER_ERROR).json(
      createErrorResponse(ERROR_MESSAGES.INTERNAL_ERROR)
    );
  }
};

module.exports = { 
  register, 
  login,
  validateEmail,
  validatePassword,
  hashPassword,
  comparePassword
};
