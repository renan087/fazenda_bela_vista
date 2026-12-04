import uuid as uuid_lib
from datetime import date

from sqlalchemy import Date, ForeignKey, Index, Integer, Numeric, String, Text, UniqueConstraint, Uuid
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


class Plot(Base):
    __tablename__ = "plots"
    # Nome unico dentro da fazenda (outras fazendas e contas podem repetir "Talhao 1").
    __table_args__ = (UniqueConstraint("farm_id", "name", name="uq_plots_farm_name"),
                      Index("ux_plots_uuid", "uuid", unique=True))

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    area_hectares: Mapped[float] = mapped_column(Numeric(10, 2), nullable=False)
    location: Mapped[str] = mapped_column(String(120), nullable=True)
    planting_date: Mapped[date] = mapped_column(Date, nullable=True)
    plant_count: Mapped[int] = mapped_column(nullable=False)
    spacing_row_meters: Mapped[float] = mapped_column(Numeric(8, 2), nullable=True)
    spacing_plant_meters: Mapped[float] = mapped_column(Numeric(8, 2), nullable=True)
    estimated_yield_sacks: Mapped[float] = mapped_column(Numeric(10, 2), nullable=True)
    centroid_lat: Mapped[float] = mapped_column(Numeric(10, 6), nullable=True)
    centroid_lng: Mapped[float] = mapped_column(Numeric(10, 6), nullable=True)
    boundary_geojson: Mapped[str] = mapped_column(Text, nullable=True)
    irrigation_type: Mapped[str] = mapped_column(String(40), nullable=False, default="none")
    irrigation_line_count: Mapped[int] = mapped_column(Integer, nullable=True)
    irrigation_line_length_meters: Mapped[float] = mapped_column(Numeric(10, 2), nullable=True)
    drip_spacing_meters: Mapped[float] = mapped_column(Numeric(8, 3), nullable=True)
    drip_liters_per_hour: Mapped[float] = mapped_column(Numeric(10, 2), nullable=True)
    sprinkler_count: Mapped[int] = mapped_column(Integer, nullable=True)
    sprinkler_liters_per_hour: Mapped[float] = mapped_column(Numeric(10, 2), nullable=True)
    notes: Mapped[str] = mapped_column(Text, nullable=True)
    map_color: Mapped[str] = mapped_column(String(9), nullable=True)
    group_name: Mapped[str] = mapped_column(String(80), nullable=True)
    soil_texture: Mapped[str] = mapped_column(String(20), nullable=True)
    field_reference: Mapped[str] = mapped_column(String(160), nullable=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id"), nullable=True)
    # Identidade usada pelo app (setor criado ou redesenhado no aparelho, sem internet).
    uuid: Mapped[uuid_lib.UUID] = mapped_column(Uuid, nullable=False, default=uuid_lib.uuid4)
    variety_id: Mapped[int] = mapped_column(ForeignKey("coffee_varieties.id"), nullable=True)

    farm = relationship("Farm", back_populates="plots")
    variety = relationship("CoffeeVariety", back_populates="plots")
    irrigations = relationship("IrrigationRecord", back_populates="plot", cascade="all, delete-orphan")
    fertilizations = relationship("FertilizationRecord", back_populates="plot", cascade="all, delete-orphan")
    harvests = relationship("HarvestRecord", back_populates="plot", cascade="all, delete-orphan")
    pest_incidents = relationship("PestIncident", back_populates="plot", cascade="all, delete-orphan")
    soil_analyses = relationship("SoilAnalysis", back_populates="plot", cascade="all, delete-orphan")
    input_recommendations = relationship("InputRecommendation", back_populates="plot")
    fertilization_schedules = relationship("FertilizationSchedule", back_populates="plot", cascade="all, delete-orphan")
    stock_outputs = relationship("StockOutput", back_populates="plot", cascade="all, delete-orphan")
    attachments = relationship("PlotAttachment", back_populates="plot", cascade="all, delete-orphan")
    plantings = relationship(
        "PlotPlanting", back_populates="plot", cascade="all, delete-orphan", passive_deletes=True,
        order_by="(PlotPlanting.ended_on.is_(None).desc(), PlotPlanting.planting_date.desc(), PlotPlanting.id.desc())",
    )

    @property
    def active_planting(self):
        return next((planting for planting in self.plantings if planting.ended_on is None), None)

    @property
    def past_plantings(self):
        return [planting for planting in self.plantings if planting.ended_on is not None]
