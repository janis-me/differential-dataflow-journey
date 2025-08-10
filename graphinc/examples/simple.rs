use std::rc::Rc;

use depends::{Dependencies2, DerivedNode, DiagnosticVisitor, InputNode, Resolve, Visitor};

use graphinc::internal::{
    Add, Multiply, NumberLike, NumberValueF32, NumberValueI32, VectorValueF32,
};

fn main() {
    let a = InputNode::new(NumberValueI32::new(1));
    let b = InputNode::new(NumberValueI32::new(2));
    let c = InputNode::new(NumberValueF32::new(3_f32));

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
    }
    {
        c.update(2_f32).unwrap();
        let res = times_c.resolve(&mut diagnostics_visitor).unwrap();
        println!("Answer 2: {}", res.value);
        assert_eq!(res.value, ((1 + 2) * 2));
        assert_eq!(diagnostics_visitor.recalculated.len(), 1);
        println!("Recalculated nodes: {:?}", diagnostics_visitor.recalculated);
        println!("Visited nodes: {:?}", diagnostics_visitor.visitor);
    }

    let d = InputNode::new(VectorValueF32::new(1_f32, 2_f32));

    let plus_d = DerivedNode::new(
        Dependencies2::new(Rc::clone(&d), Rc::clone(&times_c)),
        Add,
        VectorValueF32::default(),
    );

    {
        let res = plus_d.resolve(&mut diagnostics_visitor).unwrap();
        println!("Answer 3: {}", res.value);
        // d is VectorValueF32::new(1.0, 2.0) and times_c result is ((1 + 2) * 2) = 6
        // Adding scalar 6 to both components: (1 + 6, 2 + 6) = (7, 8)
        let expected_x = 1.0 + ((1 + 2) * 2) as f32;
        let expected_y = 2.0 + ((1 + 2) * 2) as f32;
        assert_eq!(res.value.x.value(), expected_x);
        assert_eq!(res.value.y.value(), expected_y);
        assert_eq!(diagnostics_visitor.recalculated.len(), 1);
        println!("Recalculated nodes: {:?}", diagnostics_visitor.recalculated);
        println!("Visited nodes: {:?}", diagnostics_visitor.visitor);
    }

    {
        c.update(4_f32).unwrap();
        let res = plus_d.resolve(&mut diagnostics_visitor).unwrap();
        println!("Answer 4: {}", res.value);
        // d is VectorValueF32::new(1.0, 2.0) and times_c result is ((1 + 2) * 4) = 12
        // Adding scalar 12 to both components: (1 + 12, 2 + 12) = (13, 14)
        let expected_x = 1.0 + ((1 + 2) * 4) as f32;
        let expected_y = 2.0 + ((1 + 2) * 4) as f32;
        assert_eq!(res.value.x.value(), expected_x);
        assert_eq!(res.value.y.value(), expected_y);
        assert_eq!(diagnostics_visitor.recalculated.len(), 2);
        println!("Recalculated nodes: {:?}", diagnostics_visitor.recalculated);
        println!("Visited nodes: {:?}", diagnostics_visitor.visitor);
    }
}
