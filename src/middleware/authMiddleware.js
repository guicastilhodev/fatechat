const { verifyToken } = require('../../utils/jwtUtils');

const ERROR_MESSAGES = {
  NO_TOKEN: 'Token não fornecido',
  INVALID_TOKEN: 'Token inválido',
  TOKEN_EXPIRED: 'Token expirado'
};

const extractToken = (authHeader) => {
  if (!authHeader) return null;
  return authHeader.replace(/^Bearer\s+/i, '').trim();
};

const authenticate = (req, res, next) => {
  try {
    const authHeader = req.header('Authorization');
    const token = extractToken(authHeader);

    if (!token) {
      return res.status(401).json({ 
        success: false, 
        error: ERROR_MESSAGES.NO_TOKEN 
      });
    }

    const decoded = verifyToken(token);
    
    req.userId = decoded.userId;
    req.userMail = decoded.userMail;
    req.user = {
      id: decoded.userId,
      email: decoded.userMail
    };

    console.log(`Usuário autenticado: ${decoded.userMail}`);
    next();

  } catch (error) {
    const message = error.name === 'TokenExpiredError' 
      ? ERROR_MESSAGES.TOKEN_EXPIRED 
      : ERROR_MESSAGES.INVALID_TOKEN;

    console.warn(`Falha na autenticação: ${message}`);
    return res.status(401).json({ 
      success: false, 
      error: message 
    });
  }
};

const optionalAuthenticate = (req, res, next) => {
  try {
    const authHeader = req.header('Authorization');
    const token = extractToken(authHeader);

    if (!token) {
      req.user = null;
      req.userId = null;
      req.userMail = null;
      return next();
    }

    const decoded = verifyToken(token);
    req.userId = decoded.userId;
    req.userMail = decoded.userMail;
    req.user = {
      id: decoded.userId,
      email: decoded.userMail
    };

    next();
  } catch (error) {
    req.user = null;
    req.userId = null;
    req.userMail = null;
    next();
  }
};

module.exports = { 
  authenticate,
  optionalAuthenticate,
  extractToken
};
