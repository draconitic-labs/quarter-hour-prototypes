use doge_lean_forecaster::{book::{Book,KalshiBook},config::Config,decision::fee,execution::{ExecutionOwner,MockTransport,Transport},fixed_point::Fixed8,settlement::SettlementGeometry,source,types::{Side,SourceId,Target,TimeInForce}};

#[test]
fn fixed_point_parses_rounds_and_formats(){let value="0.123456789".parse::<Fixed8>().unwrap();assert_eq!(value.format(8),"0.12345679");assert!((value.as_f64()-0.12345679).abs()<1e-12);}

#[test]
fn equality_resolves_yes_and_official_replaces_provisional(){let mut geometry=SettlementGeometry::new(7,true);geometry.set_opening_target(0.2);for i in 0..60{assert!(geometry.put_closing(i,0.2,false,i as i64));}assert_eq!(geometry.resolves_yes(),Some(true));assert!(geometry.put_closing(0,0.199999,true,0));assert_eq!(geometry.present_count(),60);assert!((geometry.closing_raw().unwrap()-(59.0*0.2+0.199999)/60.0).abs()<1e-12);assert!(!geometry.put_closing(0,0.21,false,0));}

#[test]
fn fee_rounds_up_to_centicent(){assert!((fee(1.0,0.5,0.07)-0.0175).abs()<1e-12);assert!((fee(0.01,0.5,0.07)-0.0002).abs()<1e-12);}

#[test]
fn executable_book_uses_depth(){let mut book=Book::default();book.update(false,0.51,1.0,1,1);book.update(false,0.52,2.0,1,1);let(price,filled)=book.executable(true,2.0).unwrap();assert!((filled-2.0).abs()<1e-12);assert!((price-0.515).abs()<1e-12);}

#[test]
fn current_coinbase_shape_parses_snapshot(){
    let message=include_str!("fixtures/coinbase_snapshot.json");
    let events=source::parse(SourceId::Coinbase,message,100);
    assert_eq!(events.len(),3);
}

#[tokio::test]
async fn reversal_is_reduce_then_refresh_then_acquire(){let mut owner=ExecutionOwner::new(Transport::Mock(MockTransport::default()),"KXDOGE15M-TEST".into());let yes=Target{side:Side::Yes,quantity:2.0,time_in_force:TimeInForce::ImmediateOrCancel,expected_net_dollars:0.02,limit_price:0.45,reduce_limit_price:0.55,reason:"test".into()};assert!(owner.apply_target(&yes,|_|yes.clone()).await.accepted);let no=Target{side:Side::No,quantity:2.0,time_in_force:TimeInForce::ImmediateOrCancel,expected_net_dollars:0.03,limit_price:0.44,reduce_limit_price:0.44,reason:"turn".into()};assert!(owner.apply_target(&no,|_|no.clone()).await.accepted);assert_eq!(owner.position.side,Side::No);let requests=owner.mock_requests().unwrap();assert_eq!(owner.mock_cancel_calls(),Some(1));assert_eq!(requests.len(),3);assert!(requests[1].reduce_only);assert_eq!(requests[1].order_side,Side::No);assert!(!requests[2].reduce_only);assert_eq!(requests[2].order_side,Side::No);}

#[test]
fn default_config_starts_without_live_orders(){let config=Config::default();assert!(!config.live_execution);assert!(!config.live_sources);let _book=KalshiBook::default();}
