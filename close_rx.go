package syslogrx

func (r *Receiver) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	if r.sink != nil {
		r.sink.Clear()
		return r.sink.Close()
	}
	return nil
}

func (r *Receiver) CloseFlushCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0
	}
	if r.sink != nil {
		// 先 Flush 量取尚未吐完的积压，再 Close 关闭底层；
		// 不能在 Flush 之前 Clear，否则积压被丢弃，计数恒为 0，
		// 末班日志对不上船运台账。
		flushed := r.sink.Flush()
		_ = r.sink.Close()
		r.ring = nil
		r.closed = true
		return len(flushed)
	}
	r.closed = true
	return 0
}
