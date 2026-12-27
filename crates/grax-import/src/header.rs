//! The header line: what each column is.

use crate::error::clip;
use crate::fields::Fields;
use crate::value::Scalar;
use crate::{Options, Reason};

/// What a file group holds, with the labels or type given for the whole group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupKind {
    Nodes { labels: Vec<String> },
    Relationships { rel_type: Option<String> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SpaceId(pub u32);

/// The ID spaces of an import, shared by all its file groups.
#[derive(Debug, Default)]
pub struct Spaces(Vec<Option<String>>);

impl Spaces {
    /// `None` is the space of columns that name none.
    pub fn name(&self, id: SpaceId) -> Option<&str> {
        self.0[id.0 as usize].as_deref()
    }

    fn id(&mut self, name: Option<&str>) -> SpaceId {
        let found = self.0.iter().position(|known| known.as_deref() == name);
        let index = found.unwrap_or_else(|| {
            self.0.push(name.map(str::to_owned));
            self.0.len() - 1
        });
        SpaceId(index as u32)
    }
}

pub(crate) enum Kind {
    Id {
        space: SpaceId,
        property: Option<usize>,
    },
    Start(SpaceId),
    End(SpaceId),
    Label,
    Type,
    Ignore,
    Property {
        property: usize,
        scalar: Scalar,
        array: bool,
    },
}

pub(crate) struct Column {
    /// The header cell, fit for a message.
    pub(crate) title: String,
    pub(crate) kind: Kind,
}

pub struct Header {
    pub(crate) columns: Vec<Column>,
    pub(crate) group: GroupKind,
    properties: Vec<String>,
}

type Refusal = (Option<String>, Reason);

impl Header {
    /// Property names in column order; a row refers to them by index.
    pub fn properties(&self) -> &[String] {
        &self.properties
    }

    pub(crate) fn parse(
        line: &str,
        group: GroupKind,
        options: &Options,
        spaces: &mut Spaces,
    ) -> Result<Self, Refusal> {
        let names: Vec<&String> = match &group {
            GroupKind::Nodes { labels } => labels.iter().collect(),
            GroupKind::Relationships { rel_type } => rel_type.iter().collect(),
        };
        for name in names {
            check_name(name).map_err(|reason| (None, reason))?;
        }
        if line.is_empty() {
            return Err((None, Reason::NoHeader));
        }
        let mut fields = Fields::default();
        fields
            .split(line, options.delimiter, options.quote)
            .map_err(|(_, reason)| (None, reason))?;

        let mut header = Header {
            columns: Vec::with_capacity(fields.len()),
            group,
            properties: Vec::new(),
        };
        for index in 0..fields.len() {
            let cell = fields.get(line, index).0;
            let title = clip(cell);
            match header.column(cell, spaces) {
                Ok(kind) => header.columns.push(Column { title, kind }),
                Err(reason) => return Err((Some(title), reason)),
            }
        }
        header.check().map_err(|reason| (None, reason))?;
        Ok(header)
    }

    fn column(&mut self, cell: &str, spaces: &mut Spaces) -> Result<Kind, Reason> {
        let (name, declared) = cell.split_once(':').unwrap_or((cell, "string"));
        if declared.contains('{') {
            return Err(Reason::HeaderOptions(clip(declared)));
        }
        let (word, space) = match declared.split_once('(') {
            Some((word, rest)) => match rest.strip_suffix(')') {
                Some("") => return Err(Reason::EmptySpace),
                Some(space) => (word, Some(space)),
                None => return Err(Reason::UnknownType(clip(declared))),
            },
            None => (declared, None),
        };
        let nodes = matches!(self.group, GroupKind::Nodes { .. });
        let allowed = |wanted: bool| {
            if wanted {
                Ok(())
            } else {
                Err(Reason::WrongKind(clip(declared)))
            }
        };
        match word {
            "ID" => {
                allowed(nodes)?;
                let property = (!name.is_empty())
                    .then(|| self.property(name))
                    .transpose()?;
                let space = spaces.id(space);
                return Ok(Kind::Id { space, property });
            }
            "START_ID" => {
                allowed(!nodes)?;
                return Ok(Kind::Start(spaces.id(space)));
            }
            "END_ID" => {
                allowed(!nodes)?;
                return Ok(Kind::End(spaces.id(space)));
            }
            _ => {}
        }
        if space.is_some() {
            return Err(Reason::UnknownType(clip(declared)));
        }
        match word {
            "LABEL" => allowed(nodes).map(|()| Kind::Label),
            "TYPE" => allowed(!nodes).map(|()| Kind::Type),
            "IGNORE" => Ok(Kind::Ignore),
            _ => {
                let (base, array) = match word.strip_suffix("[]") {
                    Some(base) => (base, true),
                    None => (word, false),
                };
                let scalar = Scalar::named(base)?;
                if name.is_empty() {
                    return Err(Reason::NoName);
                }
                Ok(Kind::Property {
                    property: self.property(name)?,
                    scalar,
                    array,
                })
            }
        }
    }

    fn property(&mut self, name: &str) -> Result<usize, Reason> {
        check_name(name)?;
        if self.properties.iter().any(|known| known == name) {
            return Err(Reason::Duplicate(clip(name)));
        }
        self.properties.push(name.to_owned());
        Ok(self.properties.len() - 1)
    }

    fn check(&self) -> Result<(), Reason> {
        let count = |wanted: fn(&Kind) -> bool, title: &'static str| {
            let found = self.columns.iter().filter(|c| wanted(&c.kind)).count();
            if found > 1 {
                Err(Reason::Duplicate(title.to_owned()))
            } else {
                Ok(found)
            }
        };
        match &self.group {
            GroupKind::Nodes { .. } => {
                count(|k| matches!(k, Kind::Id { .. }), ":ID")?;
            }
            GroupKind::Relationships { rel_type } => {
                if count(|k| matches!(k, Kind::Start(_)), ":START_ID")? == 0 {
                    return Err(Reason::Missing(":START_ID"));
                }
                if count(|k| matches!(k, Kind::End(_)), ":END_ID")? == 0 {
                    return Err(Reason::Missing(":END_ID"));
                }
                if count(|k| matches!(k, Kind::Type), ":TYPE")? == 0 && rel_type.is_none() {
                    return Err(Reason::Missing(":TYPE"));
                }
            }
        }
        Ok(())
    }
}

pub(crate) fn check_name(name: &str) -> Result<(), Reason> {
    grax_query::validate_identifier(name).map_err(|_| Reason::Name(clip(name)))
}
