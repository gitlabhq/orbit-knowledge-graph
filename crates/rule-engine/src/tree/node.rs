use super::{Editable, Tree, TreeData};
use crate::Id;
use crate::intern::Symbols;
use crate::state::Stage;

#[derive(Clone, Copy, Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Tag {
    pub key: u32,
    pub val: u32,
}

#[derive(Clone, Copy, Debug, Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Node {
    pub kind: u16,
    pub field: u16,
    pub sym: u32,
    pub start: u32,
    pub end: u32,
    pub start_row: u32,
    pub start_col: u32,
    pub end_row: u32,
    pub end_col: u32,
    pub synth: bool,
    pub named: bool,
    pub lifted: bool,
    pub labelled: bool,
}

impl TreeData {
    pub fn text<'a>(&'a self, id: Id<Node>, symbols: &'a Symbols) -> &'a str {
        let node = self.node(id);
        if node.sym != 0 {
            return symbols.syms.resolve(node.sym);
        }
        if node.synth || !node.named {
            return "";
        }
        self.source
            .get(node.start as usize..node.end as usize)
            .unwrap_or("")
    }

    pub fn sym_of(&self, id: Id<Node>, symbols: &Symbols) -> u32 {
        let node = self.node(id);
        if node.sym != 0 {
            return node.sym;
        }
        match self.text(id, symbols) {
            "" => 0,
            text => symbols.syms.intern(text),
        }
    }
}

impl<S: Stage> Tree<S>
where
    Self: Editable,
{
    /// Keeps only the vocabulary's nodes with their text turned into
    /// symbols, and drops the source.
    pub fn keep_vocabulary(&mut self, symbols: &Symbols) {
        let order: Vec<_> = self.root().descendants().map(|c| c.index()).collect();
        for id in order {
            if !symbols.in_vocabulary(self.node(id).kind) {
                let children: Vec<_> = self.cursor(id).children().map(|c| c.index()).collect();
                for child in children {
                    if symbols.in_vocabulary(self.node(child).kind) {
                        self.node_mut(child).lifted = true;
                    }
                    self.detach(child);
                    self.insert_before(id, child);
                }
                self.remove_subtree(id);
            } else {
                self.node_mut(id).field = 0;
            }
        }
        let order: Vec<_> = self.root().subtree().map(|c| c.index()).collect();
        for id in order {
            let sym = self.sym_of(id, symbols);
            self.node_mut(id).sym = sym;
        }
        self.source = std::sync::Arc::from("");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(kind: u16, sym: u32) -> Node {
        Node {
            kind,
            sym,
            named: true,
            ..Default::default()
        }
    }

    #[test]
    fn compact_keeps_structure_and_tags_across_removed_nodes() {
        let mut tree = Tree::new(node(1, 10));
        let a = tree.append(tree.root, node(2, 20));
        let dropped = tree.append(tree.root, node(3, 30));
        let b = tree.append(tree.root, node(4, 40));
        let under_dropped = tree.append(dropped, node(5, 50));
        tree.set_tag(a, 7, 70);
        tree.set_tag(b, 8, 80);
        tree.set_tag(under_dropped, 9, 90);
        tree.remove_subtree(dropped);
        tree.compact();
        let kids: Vec<_> = tree
            .root()
            .children()
            .map(|c| (c.kind(), c.sym(), c.index().get()))
            .collect();
        assert_eq!(kids, [(2, 20, 1), (4, 40, 2)]);
        assert_eq!(tree.nodes.len(), 3);
        assert_eq!(tree.get_tag(Id::new(1), 7), Some(70));
        assert_eq!(tree.get_tag(Id::new(2), 8), Some(80));
        assert_eq!(tree.tags.len(), 2, "the removed node's tag is gone");
    }

    #[test]
    fn a_refreeze_keeps_every_id() {
        let mut tree = Tree::new(node(1, 10));
        let a = tree.append(tree.root, node(2, 20));
        let b = tree.append(tree.root, node(3, 30));
        let mut tree = tree.freeze().thaw();
        tree.remove_subtree(a);
        tree.recycle();
        let c = tree.append(b, node(4, 40));
        let tree = tree.freeze();
        assert!(tree.is_removed(a));
        assert_eq!(tree.node(b).kind, 3);
        assert_eq!(c.get(), 3);
        assert!(tree.keeps_ids());
        let order: Vec<_> = tree.root().subtree().map(|n| n.index().get()).collect();
        assert_eq!(order, [0, 2, 3]);
    }

    #[test]
    fn a_replaced_node_leaves_no_tags_behind() {
        let mut tree = Tree::new(node(1, 10));
        let replaced = tree.append(tree.root, node(2, 20));
        tree.set_tag(replaced, 7, 70);
        let replacement = tree.new_node(node(3, 30));
        tree.replace(replaced, vec![replacement]);
        assert!(tree.is_removed(replaced));
        assert_eq!(tree.get_tag(replaced, 7), None);
        assert_eq!(tree.cursor(replacement).parent().unwrap().index().get(), 0);
        let tree = tree.freeze();
        assert_eq!(
            tree.tags.keys().collect::<Vec<_>>(),
            Vec::<&Id<Node>>::new()
        );
    }

    #[test]
    fn a_node_in_a_reused_slot_has_no_tags_of_the_removed_node() {
        let mut tree = Tree::new(node(1, 10));
        let removed = tree.append(tree.root, node(2, 20));
        tree.set_tag(removed, 7, 70);
        tree.remove_subtree(removed);
        assert_ne!(
            tree.new_node(node(3, 30)),
            removed,
            "not reusable before recycle"
        );
        tree.recycle();
        let reused = tree.append(tree.root, node(4, 40));
        assert_eq!(reused, removed);
        assert_eq!(tree.get_tag(reused, 7), None);
        assert_eq!(tree.node(reused).kind, 4);
        assert_eq!(tree.cursor(reused).parent().unwrap().index().get(), 0);
    }
}
