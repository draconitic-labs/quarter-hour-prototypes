use crate::types::DecisionRecord;
use tokio::{fs::OpenOptions, io::AsyncWriteExt, sync::mpsc, task::JoinHandle};
#[derive(Clone)]pub struct Recorder{sender:mpsc::Sender<DecisionRecord>}
impl Recorder{pub fn spawn(path:String,capacity:usize)->(Self,JoinHandle<anyhow::Result<()>>){let(sender,mut receiver)=mpsc::channel::<DecisionRecord>(capacity);let task=tokio::spawn(async move{let mut file=OpenOptions::new().create(true).append(true).open(path).await?;while let Some(record)=receiver.recv().await{let line=serde_json::to_vec(&record)?;file.write_all(&line).await?;file.write_all(b"\n").await?;}file.flush().await?;Ok(())});(Self{sender},task)}pub fn try_record(&self,record:DecisionRecord)->bool{self.sender.try_send(record).is_ok()}}
