package store

// lruNode represents one entry in a doubly linked list ordered from
// most recently used (head.next) to least recently used (tail.prev).
type lruNode struct {
	key  string
	prev *lruNode
	next *lruNode
}

// lruTracker maintains key recency in O(1) time for insert, touch, remove, and popOldest.
// Sentinel head and tail nodes eliminate nil-pointer boundary checks.
type lruTracker struct {
	head  *lruNode
	tail  *lruNode
	nodes map[string]*lruNode
}

func newLRUTracker() *lruTracker {
	head := &lruNode{}
	tail := &lruNode{}
	head.next = tail
	tail.prev = head

	return &lruTracker{
		head:  head,
		tail:  tail,
		nodes: make(map[string]*lruNode),
	}
}

// touch marks key as most recently used, inserting it if absent.
func (l *lruTracker) touch(key string) {
	if node, ok := l.nodes[key]; ok {
		l.moveToFront(node)
		return
	}
	node := &lruNode{key: key}
	l.nodes[key] = node
	l.insertAfterHead(node)
}

// remove unlinks key from the tracker if present.
func (l *lruTracker) remove(key string) {
	node, ok := l.nodes[key]
	if !ok {
		return
	}
	l.unlink(node)
	delete(l.nodes, key)
}

// popOldest removes and returns the least recently used key.
func (l *lruTracker) popOldest() (string, bool) {
	oldest := l.tail.prev
	if oldest == l.head {
		return "", false
	}
	l.unlink(oldest)
	delete(l.nodes, oldest.key)
	return oldest.key, true
}

func (l *lruTracker) len() int {
	return len(l.nodes)
}

// keys returns tracked keys ordered from most recently used (index 0) to least recently used.
func (l *lruTracker) keys(limit int) []string {
	total := len(l.nodes)
	if limit > 0 && limit < total {
		total = limit
	}
	res := make([]string, 0, total)
	for cur := l.head.next; cur != l.tail; cur = cur.next {
		if limit > 0 && len(res) >= limit {
			break
		}
		res = append(res, cur.key)
	}
	return res
}

func (l *lruTracker) clear() {
	l.head.next = l.tail
	l.tail.prev = l.head
	l.nodes = make(map[string]*lruNode)
}

func (l *lruTracker) moveToFront(node *lruNode) {
	l.unlink(node)
	l.insertAfterHead(node)
}

func (l *lruTracker) insertAfterHead(node *lruNode) {
	first := l.head.next
	node.prev = l.head
	node.next = first
	l.head.next = node
	first.prev = node
}

func (l *lruTracker) unlink(node *lruNode) {
	node.prev.next = node.next
	node.next.prev = node.prev
	node.prev = nil
	node.next = nil
}
