//! Имитация публикации. Реестр заменяется последним, уже после переноса
//! всех блоков. Между этими шагами повтор POST завершает ту же фиксацию.
use super::*;
use crate::protocol::{Receipt, batch_hash};

pub struct SimulatedPublisher(pub(super) SimulatedInputStore);

impl Publisher for SimulatedPublisher {
    fn post(&self, request: &PublishRequest) -> Result<Publication> {
        self.answer(request, None)
    }

    fn poll(&self, request: &PublishRequest, operation_id: &str) -> Result<Publication> {
        self.answer(request, Some(operation_id))
    }
}

fn conflict(message: &str) -> Publication {
    Publication::Refused(Refusal::Conflict(message.into()))
}

impl SimulatedPublisher {
    fn answer(&self, req: &PublishRequest, operation: Option<&str>) -> Result<Publication> {
        let input = &self.0;
        let mut att = input.load_attempt(&req.attempt_id)?;
        if req
            != &PublishRequest::new(
                &att.entry,
                input.publication_generation(&att.entry)?,
                att.batch_id.parse()?,
                att.id.clone(),
                req.parts.clone(),
            )?
            || att.phase == Phase::Aborted
            || (att.phase == Phase::Frozen && att.manifest != req.parts)
        {
            return Ok(conflict("другой номер, поколение или манифест"));
        }
        let first = att.phase == Phase::Open;
        let operation_id = hex(&Sha256::digest(att.id.as_bytes())[..16]);
        if let Some(id) = operation
            && (first || id != operation_id)
        {
            return Ok(Publication::OperationMissing);
        }
        let faults = input.faults(&att.entry);
        if first {
            if !input.owns_entry(&att)? {
                return Ok(conflict("чужой черновик"));
            }
            att.phase = Phase::Frozen;
            att.manifest = req.parts.clone();
            att.checks_left = faults.slow_check;
            input.save_attempt(&att)?;
            input.latest_cache.lock().unwrap().remove(&att.id);
        }
        if let Some(refusal) = att.refusal {
            return Ok(Publication::Refused(refusal));
        }
        let result = if att.checks_left > 0 {
            if operation.is_some() {
                att.checks_left -= 1;
                input.save_attempt(&att)?;
            }
            Publication::Checking { operation_id }
        } else {
            self.commit(&att)?
        };
        if let Publication::Refused(reason) = &result {
            att.refusal = Some(reason.clone());
            input.save_attempt(&att)?;
        }
        if first && faults.drop_response {
            bail!("связь потеряна после POST");
        }
        Ok(result)
    }

    fn commit(&self, att: &Attempt) -> Result<Publication> {
        let input = &self.0;
        let mut prefix = input.registry(&att.entry, att.generation)?;
        let dir = input.batch_dir(&att.key, att.generation, &att.batch_id);
        let blocks = dir.join("blocks");
        let draft = input.draft_dir(&att.id);
        let record = input.batch_record(&att.key, att.generation, &att.batch_id)?;
        let replay = prefix.batches.contains(&att.batch_id);
        if !replay
            && (!input.owns_entry(att)? || att.batch_id != (prefix.batches.len() + 1).to_string())
        {
            return Ok(conflict("нет предшественника или сменился черновик"));
        }
        if replay && record.is_none() {
            bail!("потеряна запись опубликованной поставки")
        }
        if let Some(rec) = &record
            && (rec.parts != att.manifest
                || rec.attempt_id != att.id
                || rec.entry != att.entry
                || rec.generation != att.generation
                || rec.batch_id != att.batch_id)
        {
            return Ok(conflict("поставка уже закреплена с другим составом"));
        }
        let moved = blocks.try_exists()?;
        let verified = match input.verify(att, if moved { &blocks } else { &draft })? {
            Ok(v) => v,
            Err(e) if replay => return Ok(conflict(&format!("{e:?}"))),
            Err(e) => return Ok(Publication::Refused(e)),
        };
        if let Some(rec) = &record
            && verified.pairs != rec.pairs
        {
            return Ok(conflict("изменились пары зафиксированной поставки"));
        }
        let accepted_at = record.map(|r| r.accepted_at).unwrap_or_else(now);
        if !replay {
            if let Some(v) = input.faults(&att.entry).reject_version
                && att.manifest.iter().any(|p| p.version == v)
            {
                return Ok(Publication::Refused(Refusal::Rejected(format!(
                    "проверка отклонила часть ветви {v}"
                ))));
            }
            if let (Some(a), Some(b)) = (&prefix.id_kind, &verified.id_kind)
                && a != b
            {
                return Ok(Publication::Refused(Refusal::Rejected(format!(
                    "тип ключа истории {a}, в поставке {b}"
                ))));
            }
            if let (Some(a), Some(b)) = (&prefix.scale, &verified.scale)
                && a != b
            {
                return Ok(Publication::Refused(Refusal::Rejected(format!(
                    "шкала revision истории {a}, в поставке {b}"
                ))));
            }
            // Сервер всегда проверяет ВСЮ историю независимо от окна загрузчика.
            let mut duplicates = Vec::new();
            let mut lookup = verified
                .delivered
                .prepare("SELECT EXISTS(SELECT 1 FROM delivered WHERE pair=?)")?;
            input.visit(&prefix, |_, row| {
                let pair = Pair::new(row.id.clone(), row.revision.clone());
                if lookup.query_row([serde_json::to_string(&pair)?], |r| r.get::<_, bool>(0))? {
                    duplicates.push(pair)
                }
                Ok(())
            })?;
            if duplicates.len() == 1 {
                return Ok(Publication::Refused(Refusal::Duplicate(
                    duplicates.remove(0),
                )));
            }
            if !duplicates.is_empty() {
                return Ok(Publication::Refused(Refusal::ConfirmedDuplicates(
                    duplicates,
                )));
            }
            let rec = BatchRecord {
                entry: att.entry.clone(),
                generation: att.generation,
                batch_id: att.batch_id.clone(),
                attempt_id: att.id.clone(),
                accepted_at: accepted_at.clone(),
                formats: att.formats.clone(),
                parts: att.manifest.clone(),
                pairs: verified.pairs,
                blocks_dir: "blocks".into(),
            };
            durable_dir(&dir)?;
            if !moved {
                fs::rename(draft, &blocks)?;
            }
            store(&dir.join("batch.json"), &rec)?;
            prefix.batches.push(att.batch_id.clone());
            prefix.scale = prefix.scale.or(verified.scale);
            prefix.id_kind = prefix.id_kind.or(verified.id_kind);
            store(&input.accepted_path(&att.key, att.generation), &prefix)?;
        }
        Ok(Publication::Published(Receipt {
            status: "published".into(),
            source: att.entry.clone(),
            generation: input.publication_generation(&att.entry)?,
            batch_id: att.batch_id.parse()?,
            breaking: false,
            published_at: accepted_at,
            rows: att.manifest.iter().map(|p| p.rows as u64).sum(),
            content_hash: batch_hash(&att.manifest),
        }))
    }
}
