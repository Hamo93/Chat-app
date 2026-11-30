  socket.on('status:view', (sid) => {
    if (!me) return;
    const s = db.statuses.find(x => x.id === sid);
    if (s && s.user !== me.username && !s.views.includes(me.username)) { s.views.push(me.username); saveDB(); }
  });
  socket.on('status:delete', (sid, cb) => {
    if (!needAuth(cb)) return;
    const i = db.statuses.findIndex(x => x.id === sid && x.user === me.username);
    if (i >= 0) { db.statuses.splice(i, 1); saveDB(); io.emit('status:new'); }
    cb && cb({ ok: i >= 0 });
  });

  // المكالمات: السيرفر يمرّر الإشارات فقط؛ الصوت والفيديو يمشيان مباشرة بين الطرفين (WebRTC)
  socket.on('call:offer', (data) => {
    if (!me) return;
    const t = db.users.find(x => x.username === data.to);
    if (!t) return;
    const call = { id: id(), from: me.username, to: t.username, type: data.type === 'video' ? 'video' : 'audio', status: 'ringing', ts: Date.now(), duration: 0 };
    db.calls.push(call); saveDB();
    io.to('user:' + t.id).emit('call:incoming', { id: call.id, from: me.username, type: call.type, sdp: data.sdp });
    socket.emit('call:ringing', { id: call.id });
  });
  const findCall = (cid) => db.calls.find(c => c.id === cid);
  socket.on('call:answer', (data) => {
    const c = findCall(data.id); if (!me || !c) return;
    c.status = 'active'; c.startedAt = Date.now(); saveDB();
    const o = db.users.find(x => x.username === c.from);
    if (o) io.to('user:' + o.id).emit('call:answer', { id: c.id, sdp: data.sdp });
  });
  socket.on('call:ice', (data) => {
    const c = findCall(data.id); if (!me || !c) return;
    const other = db.users.find(x => x.username === (c.from === me.username ? c.to : c.from));
    if (other) io.to('user:' + other.id).emit('call:ice', { id: c.id, candidate: data.candidate });
  });
  socket.on('call:end', (data) => {
    const c = findCall(data.id); if (!me || !c) return;
    if (c.status === 'active' && c.startedAt) c.duration = Math.round((Date.now() - c.startedAt) / 1000);
    c.status = data.reason === 'rejected' ? 'rejected' : (c.status === 'ringing' ? 'missed' : 'ended');
    saveDB();
    const other = db.users.find(x => x.username === (c.from === me.username ? c.to : c.from));
    if (other) io.to('user:' + other.id).emit('call:end', { id: c.id, reason: data.reason || 'ended' });
  });
  socket.on('call:log', (cb) => {
    if (!needAuth(cb)) return;
    cb(db.calls.filter(c => c.from === me.username || c.to === me.username).slice(-100).reverse());
  });

  socket.on('disconnect', () => {
    if (me && online.get(me.id) === socket.id) {
      online.delete(me.id);
      io.emit('presence', db.users.map(pubUser));
    }
  });
});

loadDB().then(() => server.listen(PORT, () => console.log('واصل شغال على http://localhost:' + PORT)))
  .catch(e => { console.error('تعذر الاتصال بقاعدة البيانات:', e.message
