use std::collections::VecDeque;

#[cfg(not(test))]
const MAX_PER_NODE: usize = 128;

pub struct RangeIter<'a> {
    nodes: &'a VecDeque<Vec<String>>,
    node_idx: usize,
    elem_idx: usize,
    remaining: usize,
}

impl<'a> Iterator for RangeIter<'a> {
    type Item = &'a String;
    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }

        while self.node_idx < self.nodes.len() && self.elem_idx >= self.nodes[self.node_idx].len() {
            self.elem_idx = 0;
            self.node_idx += 1;
        }

        if self.node_idx >= self.nodes.len() {
            return None;
        }

        let item = &self.nodes[self.node_idx][self.elem_idx];
        self.elem_idx += 1;
        self.remaining -= 1;

        Some(item)
    }
}

// impl<'a> RangeIter<'a> {
//     pub fn range(nodes : &'a VecDeque<Vec<String>>, start : usize, stop : usize) -> RangeIter<'a> {
//         let count = stop.saturating_sub(start) + 1;

//         let mut node_idx = 0;
//         let mut offset = 0;

//         while node_idx < nodes.len() && offset >= nodes[node_idx].len() {
//             offset -= nodes[node_idx].len();
//             node_idx += 1;
//         }

//         RangeIter { nodes, node_idx, elem_idx: offset , remaining: count }
//     }
// }

pub struct QuickList {
    data: VecDeque<Vec<String>>,
    len: usize,
    _max_per_node: usize,
}

impl QuickList {
    pub fn new() -> Self {
        Self::with_max_per_node(MAX_PER_NODE)
    }

    fn with_max_per_node(max: usize) -> Self {
        Self {
            data: VecDeque::new(),
            len: 0,
            _max_per_node: max,
        }
    }

    pub fn range(&self, start: usize, stop: usize) -> RangeIter<'_> {
        let count = stop.saturating_sub(start) + 1;

        let mut node_idx = 0;
        let mut offset = start;

        while node_idx < self.data.len() && offset >= self.data[node_idx].len() {
            offset -= self.data[node_idx].len();
            node_idx += 1;
        }

        RangeIter {
            nodes: &self.data,
            node_idx,
            elem_idx: offset,
            remaining: count,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn from_vec(vec: Vec<String>) -> Self {
        if vec.is_empty() {
            return Self {
                data: VecDeque::new(),
                len: 0,
                _max_per_node: MAX_PER_NODE,
            };
        }

        let len = vec.len();
        let num_of_nodes = vec.len().div_ceil(MAX_PER_NODE);
        let mut data: VecDeque<Vec<String>> = VecDeque::with_capacity(num_of_nodes);
        let mut iter = vec.into_iter();
        loop {
            let node = iter.by_ref().take(MAX_PER_NODE).collect::<Vec<String>>();
            if node.is_empty() {
                break;
            }
            data.push_back(node);
        }

        Self {
            data: data,
            len: len,
            _max_per_node: MAX_PER_NODE,
        }
    }

    pub fn push_back(&mut self, elem: String) {
        // Second arm works correctly because mutable borrow from back_mut is not used => immediately dropped
        match self.data.back_mut() {
            Some(node) if node.len() < MAX_PER_NODE => node.push(elem),
            _ => self.data.push_back(vec![elem]),
        }
        self.len += 1;
    }

    pub fn push_front(&mut self, elem: String) {
        match self.data.front_mut() {
            Some(node) if node.len() < MAX_PER_NODE => node.insert(0, elem),
            _ => self.data.push_front(vec![elem]),
        }
        self.len += 1;
    }

    pub fn extend_back(&mut self, vec: Vec<String>) {
        if vec.is_empty() {
            return;
        }
        self.len += vec.len();

        let mut iter = vec.into_iter();

        if let Some(node) = self.data.back_mut()
            && node.len() < MAX_PER_NODE
        {
            node.extend(iter.by_ref().take(MAX_PER_NODE - node.len()));
        }

        loop {
            let vec = iter.by_ref().take(MAX_PER_NODE).collect::<Vec<String>>();
            if vec.is_empty() {
                break;
            }
            self.data.push_back(vec);
        }
    }

    pub fn extend_front(&mut self, mut vec: Vec<String>) {
        // extend_front([a,b,c]) -> c,b,a
        if vec.is_empty() {
            return;
        }

        self.len += vec.len();
        vec.reverse();

        if let Some(node) = self.data.front_mut()
            && node.len() < MAX_PER_NODE
        {
            if vec.len() <= (MAX_PER_NODE - node.len()) {
                node.splice(0..0, vec);
                return;
            } else {
                let pos = vec.len() + node.len() - MAX_PER_NODE;
                node.splice(0..0, vec.drain(pos..));
            }
        }

        loop {
            if vec.len() <= MAX_PER_NODE {
                self.data.push_front(vec);
                break;
            } else {
                self.data
                    .push_front(vec.drain((vec.len() - MAX_PER_NODE)..).collect())
            }
        }
    }

    pub fn pop_front(&mut self, num: usize) -> Vec<String> {
        let mut remaining = num.min(self.len);
        self.len -= remaining;
        let mut result: Vec<String> = Vec::with_capacity(remaining);

        while remaining > 0 {
            let node = self.data.front_mut().unwrap();
            if remaining >= node.len() {
                remaining -= node.len();
                result.extend(self.data.pop_front().unwrap());
            } else {
                result.extend(node.drain(0..remaining));
                remaining = 0;
            }
        }

        result
    }

    pub fn pop_back(&mut self, num: usize) -> Vec<String> {
        let mut remaining = num.min(self.len);
        self.len -= remaining;
        let mut result: Vec<String> = Vec::with_capacity(remaining);

        while remaining > 0 {
            let node = self.data.back_mut().unwrap();
            if remaining >= node.len() {
                remaining -= node.len();
                result.extend(self.data.pop_back().unwrap());
            } else {
                result.extend(node.drain(node.len() - remaining..));
                remaining = 0;
            }
        }

        result.reverse();
        result
    }
}

#[cfg(test)]
const MAX_PER_NODE: usize = 2;
#[cfg(test)]
mod test {
    use super::QuickList;

    fn _flat(q: &QuickList) -> Vec<String> {
        q.data.iter().flatten().cloned().collect()
    }

    fn _nodes_len(q: &QuickList) -> Vec<usize> {
        q.data.iter().map(|n| n.len()).collect()
    }

    #[test]
    fn test_push_back() {
        let mut q = QuickList::new();
        for s in ["a", "b", "c"] {
            q.push_back(s.into());
        }
        assert_eq!(q.len(), 3);
        assert_eq!(_flat(&q), ["a", "b", "c"]);
        assert_eq!(_nodes_len(&q), [2, 1]);
    }

    #[test]
    fn test_empty() {
        let mut q = QuickList::from_vec(vec![]);
        assert!(q.is_empty());
        assert_eq!(q.len(), 0);
        assert_eq!(_flat(&q).is_empty(), true);
        //
        q.extend_back(vec![]);
        assert!(q.is_empty());
        assert_eq!(q.len(), 0);
        assert_eq!(_flat(&q).is_empty(), true);
        //
        q.extend_front(vec![]);
        assert!(q.is_empty());
        assert_eq!(q.len(), 0);
        assert_eq!(_flat(&q).is_empty(), true);
    }

    #[test]
    fn test_push_front() {
        let mut q = QuickList::new();
        assert_eq!(q.is_empty(), true);
        for s in ["a", "b", "c"] {
            q.push_front(s.into());
        }

        assert_eq!(q.len(), 3);
        assert_eq!(_flat(&q), ["c", "b", "a"]);
        assert_eq!(_nodes_len(&q), [1, 2]);
    }

    #[test]
    fn test_from_vec() {
        let q = QuickList::from_vec(vec!["a".into(), "b".into(), "c".into()]);
        assert_eq!(q.len(), 3);
        assert_eq!(_flat(&q), ["a", "b", "c"]);
        assert_eq!(_nodes_len(&q), [2, 1]);
    }

    #[test]
    fn test_extend_back() {
        let mut q = QuickList::new();
        q.extend_back(vec!["a".into(), "b".into(), "c".into()]);
        assert_eq!(q.len(), 3);
        assert_eq!(_flat(&q), ["a", "b", "c"]);
        assert_eq!(_nodes_len(&q), [2, 1]);
    }

    #[test]
    fn test_extend_back_complex() {
        let mut q = QuickList::new();
        q.push_back("a".into());
        let mut vec: Vec<String> = Vec::new();
        for s in ["a", "b", "c"] {
            vec.push(s.into());
        }
        q.extend_back(vec);
        assert_eq!(q.len(), 4);
        assert_eq!(_flat(&q), ["a", "a", "b", "c"]);
        assert_eq!(_nodes_len(&q), [2, 2]);
    }

    #[test]
    fn test_extend_front() {
        let mut q = QuickList::new();
        let mut vec = Vec::<String>::new();
        for s in ["a", "b", "c"] {
            vec.push(s.into());
        }
        q.extend_front(vec);
        assert_eq!(q.len(), 3);
        assert_eq!(_flat(&q), ["c", "b", "a"]);
        assert_eq!(_nodes_len(&q), [1, 2]);

        let mut q = QuickList::new();
        let mut vec: Vec<String> = Vec::new();
        for s in ["a", "b", "c", "d", "e", "f", "g"] {
            vec.push(s.into());
        }
        q.extend_front(vec.clone());
        vec.reverse();
        assert_eq!(q.len(), vec.len());
        assert_eq!(_nodes_len(&q), [1, 2, 2, 2]);
        assert_eq!(_flat(&q), vec);
    }

    #[test]
    fn test_extend_front_complex() {
        let mut q = QuickList::from_vec(vec!["a".into()]);
        let mut vec = Vec::<String>::new();
        for s in ["a", "b", "c"] {
            vec.push(s.into());
        }
        q.extend_front(vec);
        assert_eq!(q.len(), 4);
        assert_eq!(_flat(&q), ["c", "b", "a", "a"]);
        assert_eq!(_nodes_len(&q), [2, 2]);
    }

    #[test]
    fn test_complex() {
        let mut vec: Vec<String> = Vec::new();
        for s in ["a", "a", "b", "c", "c"] {
            vec.push(s.into());
        }
        let mut q = QuickList::from_vec(vec.clone());
        assert_eq!(q.is_empty(), false);
        assert_eq!(q.len(), 5);
        assert_eq!(_flat(&q), vec);
        assert_eq!(_nodes_len(&q), [2, 2, 1]);

        //
        vec.push("abacaba".into());
        q.push_back("abacaba".into());
        vec.insert(0, "cababa".into());
        q.push_front("cababa".into());
        assert_eq!(q.len(), vec.len());
        assert_eq!(_flat(&q), vec);
        assert_eq!(_nodes_len(&q), [1, 2, 2, 2]);
        //

        let mut new_vec = vec!["e", "f", "g"]
            .into_iter()
            .map(|e| String::from(e))
            .collect::<Vec<String>>();
        vec.extend(new_vec.iter().cloned());
        q.extend_back(new_vec.clone());
        assert_eq!(q.len(), vec.len());
        assert_eq!(_flat(&q), vec);
        assert_eq!(_nodes_len(&q), [1, 2, 2, 2, 2, 1]);
        q.extend_front(new_vec.clone());
        new_vec.reverse();
        vec.splice(0..0, new_vec);
        assert_eq!(q.len(), vec.len());
        assert_eq!(_flat(&q), vec);
        assert_eq!(_nodes_len(&q), [2, 2, 2, 2, 2, 2, 1]);
    }

    #[test]
    fn test_split() {
        let mut vec_1: Vec<String> = vec!["a".into(), "b".into()];
        let mut vec_2: Vec<String> = vec!["c".into(), "d".into(), "e".into()];
        let mut q = QuickList::from_vec(vec_1.clone());
        assert_eq!(q.len(), vec_1.len());
        assert_eq!(_nodes_len(&q), [2]);
        assert_eq!(_flat(&q), vec_1);
        q.extend_back(vec_1.clone());
        vec_1.append(&mut vec_1.clone());
        assert_eq!(q.len(), vec_1.len());
        assert_eq!(_nodes_len(&q), [2, 2]);
        assert_eq!(_flat(&q), vec_1);
        //
        let mut q = QuickList::from_vec(vec_2.clone());
        assert_eq!(q.len(), 3);
        assert_eq!(_nodes_len(&q), [2, 1]);
        assert_eq!(_flat(&q), vec_2);
        q.extend_back(vec_2.clone());
        vec_2.append(&mut vec_2.clone());
        assert_eq!(q.len(), vec_2.len());
        assert_eq!(_nodes_len(&q), [2, 2, 2]);
        assert_eq!(_flat(&q), vec_2);
    }

    #[test]
    fn test_pop_front() {
        let mut vec: Vec<String> = Vec::new();
        for s in ["a", "b", "c"] {
            vec.push(s.into());
        }
        let mut q = QuickList::from_vec(vec);
        assert_eq!(q.pop_front(2), ["a", "b"]);
        assert_eq!(q.len(), 1);
        assert_eq!(_flat(&q), vec!["c"]);
        assert_eq!(_nodes_len(&q), [1]);
        assert_eq!(q.pop_front(100), ["c"]);
        assert!(q.is_empty());
    }

    #[test]
    fn probe_empty_node() {
        let mut q = QuickList::from_vec(vec![
            "a".into(),
            "b".into(),
            "c".into(),
            "d".into(),
            "e".into(),
        ]);
        assert_eq!(_nodes_len(&q), [2, 2, 1]);
        let got = q.pop_front(5);
        assert_eq!(got, ["a", "b", "c", "d", "e"]);
        assert_eq!(q.len(), 0);
        eprintln!("nodes after pop-all: {:?}", _nodes_len(&q));
        assert!(
            q.data.is_empty(),
            "data must be empty but is {:?}",
            _nodes_len(&q)
        );
    }
    #[test]
    fn probe_pop_into_partial_last() {
        let mut q = QuickList::from_vec(vec![
            "a".into(),
            "b".into(),
            "c".into(),
            "d".into(),
            "e".into(),
        ]);
        let got = q.pop_front(4);
        assert_eq!(got, ["a", "b", "c", "d"]);
        eprintln!("nodes: {:?}", _nodes_len(&q));
        assert_eq!(_nodes_len(&q), [1]);
    }

    #[test]
    fn test_pop_back() {
        let mut vec: Vec<String> = Vec::new();
        for s in ["a", "b", "c"] {
            vec.push(s.into());
        }
        let mut q = QuickList::from_vec(vec);
        assert_eq!(q.pop_back(2), ["b", "c"]);
        assert_eq!(q.len(), 1);
        assert_eq!(_flat(&q), ["a"]);
        assert_eq!(_nodes_len(&q), [1]);
        assert_eq!(q.pop_front(1000), ["a"]);
        assert!(q.is_empty())
    }

    #[test]
    fn range_within_and_across_nodes() {
        let q = QuickList::from_vec(
            vec!["a", "b", "c", "d", "e"]
                .into_iter()
                .map(Into::into)
                .collect(),
        );
        // список [a,b,c,d,e], ноды [[a,b],[c,d],[e]]
        let got: Vec<&String> = q.range(1, 3).collect(); // b,c,d — через границы нод
        assert_eq!(got, [&"b".to_string(), &"c".to_string(), &"d".to_string()]);

        let all: Vec<_> = q.range(0, 4).collect();
        assert_eq!(all.len(), 5);

        let one: Vec<_> = q.range(2, 2).collect(); // один элемент c
        assert_eq!(one, [&"c".to_string()]);
    }
}
