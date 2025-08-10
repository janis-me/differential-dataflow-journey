use std::rc::Rc;

use depends::{Dependencies2, DerivedNode, DiagnosticVisitor, InputNode, Resolve, Visitor};

use graphinc::internal::{Add, Multiply, NumberValueI8, NumberValueI32};

fn main() {
    let a = InputNode::new(NumberValueI32::new(1));
    let b = InputNode::new(NumberValueI32::new(2));
    let c = InputNode::new(NumberValueI8::new(3));

    let a_plus_b = DerivedNode::new(
        Dependencies2::new(Rc::clone(&a), Rc::clone(&b)),
        Add,
        NumberValueI32::default(),
    );

    let times_c = DerivedNode::new(
        Dependencies2::new(Rc::clone(&a_plus_b), Rc::clone(&c)),
        Multiply,
        NumberValueI32::default(),
    );

    let mut diagnostics_visitor = DiagnosticVisitor::new();

    {
        let res = times_c.resolve(&mut diagnostics_visitor).unwrap();
        println!("Answer 1: {}", res.value);
        assert_eq!(res.value, ((1 + 2) * 3));
        assert_eq!(diagnostics_visitor.recalculated.len(), 2);
        println!("Recalculated nodes: {:?}", diagnostics_visitor.recalculated);
        println!("Visited nodes: {:?}", diagnostics_visitor.visitor);
        diagnostics_visitor.clear();
    }
    {
        c.update(2).unwrap();
        let res = times_c.resolve(&mut diagnostics_visitor).unwrap();
        println!("Answer 2: {}", res.value);
        assert_eq!(res.value, ((1 + 2) * 2));
        assert_eq!(diagnostics_visitor.recalculated.len(), 1);
        println!("Recalculated nodes: {:?}", diagnostics_visitor.recalculated);
        println!("Visited nodes: {:?}", diagnostics_visitor.visitor);
        diagnostics_visitor.clear();
    }

    let d = InputNode::new(NumberValueI8::new(3));

    let plus_d = DerivedNode::new(
        Dependencies2::new(Rc::clone(&times_c), Rc::clone(&d)),
        Add,
        NumberValueI32::default(),
    );

    {
        let res = plus_d.resolve(&mut diagnostics_visitor).unwrap();
        println!("Answer 3: {}", res.value);
        assert_eq!(res.value, ((1 + 2) * 2) + 3);
        assert_eq!(diagnostics_visitor.recalculated.len(), 1);
        println!("Recalculated nodes: {:?}", diagnostics_visitor.recalculated);
        println!("Visited nodes: {:?}", diagnostics_visitor.visitor);
        diagnostics_visitor.clear();
    }

    {
        c.update(4).unwrap();
        let res = plus_d.resolve(&mut diagnostics_visitor).unwrap();
        println!("Answer 3: {}", res.value);
        assert_eq!(res.value, ((1 + 2) * 4) + 3);
        assert_eq!(diagnostics_visitor.recalculated.len(), 2);
        println!("Recalculated nodes: {:?}", diagnostics_visitor.recalculated);
        println!("Visited nodes: {:?}", diagnostics_visitor.visitor);
        diagnostics_visitor.clear();
    }
}
