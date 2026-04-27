import { createServer } from 'http';
import { Server } from 'socket.io';

const httpServer = createServer();
const io = new Server(httpServer, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  pingInterval: 25000,
  pingTimeout: 20000,
});

const rooms = new Map();
const roomUsers = new Map();
const roomMessages = new Map();
const randomQueue = [];
const randomPairs = {};
const onlineUsers = new Map();

io.on('connection', (socket) => {
  console.log('[SERVER] New connection:', socket.id);
  let currentUser = null;
  let currentRoom = null;
  let isInRandomChat = false;

  socket.on('set_user', (user) => {
    console.log('[SERVER] set_user:', user);
    currentUser = { ...user, socketId: socket.id };
    onlineUsers.set(user.username, currentUser);
    io.emit('online_users', Array.from(onlineUsers.values()));
  });

  socket.on('join_room', ({ room, user }) => {
    if (!user) return;
    
    if (!currentUser) {
      currentUser = { ...user, socketId: socket.id };
      onlineUsers.set(user.username, currentUser);
      io.emit('online_users', Array.from(onlineUsers.values()));
    }
    
    if (currentRoom) {
      socket.leave(currentRoom);
      const users = roomUsers.get(currentRoom) || [];
      roomUsers.set(currentRoom, users.filter(u => u.socketId !== socket.id));
    }

    currentRoom = room;
    socket.join(room);

    if (!rooms.has(room)) rooms.set(room, []);
    const users = (roomUsers.get(room) || []);
    if (!users.find(u => u.username === user.username)) {
      users.push({ ...user, socketId: socket.id });
      roomUsers.set(room, users);
    }

    io.to(room).emit('room_users', users);
    
    const prevMsgs = roomMessages.get(room) || [];
    const joinerSocketId = socket.id;
    prevMsgs.forEach(msg => {
      socket.emit('room_message', { ...msg, senderSocketId: msg.senderSocketId, isOwn: msg.senderSocketId === joinerSocketId });
    });
    
    console.log(`${user.username} joined room: ${room}`);
  });

  socket.on('leave_room', () => {
    if (currentRoom) {
      socket.leave(currentRoom);
      const users = roomUsers.get(currentRoom) || [];
      roomUsers.set(currentRoom, users.filter(u => u.socketId !== socket.id));
      io.to(currentRoom).emit('room_users', roomUsers.get(currentRoom) || []);
      currentRoom = null;
    }
  });

  socket.on('chat_message', (data) => {
    console.log('[SERVER] chat_message received:', data, 'from socket:', socket.id);
    console.log('[SERVER] currentRoom:', currentRoom, 'currentUser:', currentUser ? currentUser.username : 'null');
    if (!currentRoom) {
      console.log('[SERVER] ERROR: currentRoom is null! User not in any room.');
      return;
    }
    if (!currentUser) {
      console.log('[SERVER] ERROR: currentUser is null! User not set.');
      return;
    }
    const content = typeof data === 'string' ? data : data.content;
    const msgId = data.id || `${Date.now()}-${Math.random()}`;
    const timestamp = data.timestamp || Date.now();
    const senderSocketId = socket.id;
    
    const msg = { id: msgId, username: currentUser.username, content, timestamp, room: currentRoom, senderSocketId };
    console.log('[SERVER] Broadcasting room_message to room:', currentRoom, 'with msg:', msg);
    console.log('[SERVER] Sockets in room:', io.sockets.adapter.rooms.get(currentRoom));
    
    const msgs = roomMessages.get(currentRoom) || [];
    msgs.push(msg);
    roomMessages.set(currentRoom, msgs);
    if (msgs.length > 100) roomMessages.set(currentRoom, msgs.slice(-100));
    
    // Send to ALL in room including sender
    io.to(currentRoom).emit('room_message', { ...msg, isOwn: false });
  });

socket.on('private_message', ({ to, content, id, timestamp }) => {
    console.log('[SERVER] private_message event received! Payload:', { to, content, id }, 'from socket:', socket.id);
    console.log('[SERVER] Looking for recipient:', to);
    const targetUser = onlineUsers.get(to);
    console.log('[SERVER] Target user in onlineUsers?', targetUser);
    const ts = timestamp || Date.now();
    const msgId = id || `${Date.now()}-${Math.random()}`;
    console.log('[SERVER] Target user:', targetUser);
    if (targetUser) {
      console.log('[SERVER] Emitting private_message to:', targetUser.socketId);
      io.to(targetUser.socketId).emit('private_message', {
        id: msgId,
        from: currentUser.username,
        to,
        content,
        timestamp: ts
      });
    }
    console.log('[SERVER] Emitting pm_sent back to sender:', socket.id);
    socket.emit('pm_sent', { id: msgId, from: currentUser.username, to, content, timestamp: ts });
  });

  socket.on('find_random', (user) => {
    if (!currentUser) {
      currentUser = { ...user, socketId: socket.id };
      onlineUsers.set(user.username, currentUser);
      io.emit('online_users', Array.from(onlineUsers.values()));
    }
    
    if (randomQueue.find(u => u.socketId === socket.id)) return;

    randomQueue.push(currentUser);
    isInRandomChat = true;

    if (randomQueue.length >= 2) {
      const user1 = randomQueue.shift();
      const user2 = randomQueue.shift();
      randomPairs[user1.socketId] = { partner: user2 };
      randomPairs[user2.socketId] = { partner: user1 };
      io.to(user1.socketId).emit('random_match', user2);
      io.to(user2.socketId).emit('random_match', user1);
    }
  });

  socket.on('random_message', (content) => {
    if (isInRandomChat && currentUser) {
      const pair = randomPairs[socket.id];
      if (pair) {
        io.to(pair.partner.socketId).emit('random_message', { username: currentUser.username, content });
      }
    }
  });

  socket.on('skip_random', () => {
    if (currentUser && isInRandomChat) {
      const pair = randomPairs[socket.id];
      if (pair) {
        io.to(pair.partner.socketId).emit('random_disconnect');
        delete randomPairs[pair.partner.socketId];
        delete randomPairs[socket.id];
      }
      if (randomQueue.length >= 2) {
        const user1 = randomQueue.shift();
        const user2 = randomQueue.shift();
        randomPairs[user1.socketId] = { partner: user2 };
        randomPairs[user2.socketId] = { partner: user1 };
        io.to(user1.socketId).emit('random_match', user2);
        io.to(user2.socketId).emit('random_match', user1);
      }
    }
  });

  socket.on('stop_random', () => {
    for (let i = randomQueue.length - 1; i >= 0; i--) {
      if (randomQueue[i].socketId === socket.id) randomQueue.splice(i, 1);
    }
    const pair = randomPairs[socket.id];
    if (pair) {
      io.to(pair.partner.socketId).emit('random_disconnect');
      delete randomPairs[pair.partner.socketId];
      delete randomPairs[socket.id];
    }
    isInRandomChat = false;
  });

  socket.on('disconnect', () => {
    if (currentUser) {
      onlineUsers.delete(currentUser.username);
      io.emit('online_users', Array.from(onlineUsers.values()));
    }
    if (currentRoom) {
      const users = roomUsers.get(currentRoom) || [];
      roomUsers.set(currentRoom, users.filter(u => u.socketId !== socket.id));
      io.to(currentRoom).emit('room_users', roomUsers.get(currentRoom) || []);
    }
    for (let i = randomQueue.length - 1; i >= 0; i--) {
      if (randomQueue[i].socketId === socket.id) randomQueue.splice(i, 1);
    }
    if (isInRandomChat) {
      const pair = randomPairs[socket.id];
      if (pair) {
        io.to(pair.partner.socketId).emit('random_disconnect');
        delete randomPairs[pair.partner.socketId];
        delete randomPairs[socket.id];
      }
    }
  });
});

const PORT = process.env.PORT || 3001;
httpServer.listen(PORT, () => {
  console.log(`Chatiw server running on port ${PORT}`);
});