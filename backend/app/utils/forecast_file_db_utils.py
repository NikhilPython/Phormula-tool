from app import db
from app.models.user_models import StoredFile  # use your actual model name


def load_file_from_db(user_id, country, filename, month=None, year=None):
    query = db.session.query(StoredFile).filter_by(user_id=user_id, country=country, filename=filename)
    if month is not None:
        query = query.filter_by(month=str(month).lower())
    if year is not None:
        query = query.filter_by(year=str(year))
    return query.order_by(StoredFile.id.desc()).first()


def save_file_to_db(user_id, country, filename, file_bytes, kind, month, year, content_type):
    # Regeneration replaces the period's workbook rather than violating its unique key.
    existing = db.session.query(StoredFile).filter_by(
        user_id=user_id, country=country, kind=kind, month=month, year=year,
    ).first()
    if existing:
        existing.filename = filename
        existing.data = file_bytes
        existing.content_type = content_type
        db.session.commit()
        return existing
    row = StoredFile(
        user_id=user_id,
        country=country,
        filename=filename,
        data=file_bytes,   # ✅ correct column name
        kind=kind,
        month=month,
        year=year,
        content_type=content_type,
    )
    db.session.add(row)
    db.session.commit()
    return row
