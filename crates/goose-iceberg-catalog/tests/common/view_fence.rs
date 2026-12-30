// Copyright 2026 GeeseLabs Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Exercise the same inherent methods on both pointer-based catalogs.
macro_rules! check_view_fence {
    ($catalog:ident, $id:ident, $schema:expr) => {{
        use goose_iceberg_catalog::CatalogObjectKind;
        let create = CreateViewRequest::new(
            $schema,
            vec![ViewRepresentation::goose_sql("SELECT * FROM orders")],
            vec!["analytics".into()],
            1000,
        )
        .with_properties(BTreeMap::from([(
            MANAGED_BY_PROPERTY.into(),
            "pipeline".into(),
        )]));
        let replace = ReplaceViewRequest::new(
            $schema,
            vec![ViewRepresentation::goose_sql(
                "SELECT * FROM orders WHERE id > 0",
            )],
            vec!["analytics".into()],
            2000,
        );
        let denied = |err: goose_iceberg_catalog::CatalogStoreError| {
            assert!(
                matches!(err.downcast_ref::<CatalogError>(),Some(CatalogError::OwnershipConflict{managed_by,..}) if managed_by == "pipeline")
            )
        };
        for owner in [WriteOrigin::managed("pipeline"), WriteOrigin::Override] {
            for conditional in [true, false] {
                assert_eq!($catalog.resolve_object(&$id)?, None);
                let first = $catalog.create_view(&$id, create.clone())?;
                assert_eq!(
                    $catalog.resolve_object(&$id)?,
                    Some(CatalogObjectKind::View)
                );
                let tag = first.etag.as_deref().unwrap();
                denied(
                    $catalog
                        .replace_view(&$id, replace.clone())
                        .unwrap_err(),
                );
                denied($catalog.drop_view(&$id).unwrap_err());
                denied(
                    $catalog
                        .drop_view_if_match(&$id, tag)
                        .unwrap_err(),
                );
                for other in [WriteOrigin::Adhoc, WriteOrigin::managed("other")] {
                    denied(
                        $catalog
                            .replace_view_with_origin(&$id, replace.clone(), &other)
                            .unwrap_err(),
                    );
                    denied(
                        $catalog
                            .drop_view_with_origin(&$id, &other)
                            .unwrap_err(),
                    );
                    denied(
                        $catalog
                            .drop_view_if_match_with_origin(&$id, tag, &other)
                            .unwrap_err(),
                    );
                }
                let next =
                    $catalog.replace_view_with_origin(&$id, replace.clone(), &owner)?;
                assert_eq!(next.metadata.properties, first.metadata.properties);
                let err = $catalog
                    .drop_view_if_match_with_origin(&$id, tag, &owner)
                    .unwrap_err();
                assert!(matches!(
                    err.downcast_ref::<CatalogError>(),
                    Some(CatalogError::CommitConflict { .. })
                ));
                if conditional {
                    $catalog.drop_view_if_match_with_origin(
                        &$id,
                        next.etag.as_deref().unwrap(),
                        &owner,
                    )?;
                } else {
                    $catalog.drop_view_with_origin(&$id, &owner)?;
                }
                assert_eq!($catalog.resolve_object(&$id)?, None);
            }
        }
        $catalog.create_view(&$id, create)?;
    }};
}
