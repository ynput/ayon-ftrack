import collections

import ayon_api

from ftrack_common import (
    create_chunks,
    ServerAction,
    get_service_ftrack_icon_url,
    is_ftrack_enabled_in_settings,
    CUST_ATTR_KEY_SERVER_ID,
)


class SyncLinksFromFtrackAction(ServerAction):
    """Create AYON links based on ftrack links of a project.

    User chooses which AYON link type is used for each combination of
    folder and task. Links that already exist in AYON are skipped.
    """

    identifier = "sync.links.from.ftrack.to.ayon"
    label = "AYON Admin"
    variant = "- Sync links to AYON"
    description = "Synchronize links based on ftrack"
    icon = get_service_ftrack_icon_url("AYONAdmin.svg")

    role_list = ["Administrator", "Project Manager"]

    settings_key = "sync_from_ftrack"

    def discover(self, session, entities, event):
        """Show only on project."""
        if (
            len(entities) != 1
            or entities[0].entity_type.lower() != "project"
        ):
            return False

        ftrack_settings = self.get_ftrack_settings(session, event, entities)
        if not is_ftrack_enabled_in_settings(ftrack_settings):
            return False
        return self.valid_roles(session, entities, event)

    def interface(self, session, entities, event):
        if event["data"].get("values"):
            return None

        project = self.get_project_from_entity(entities[0])
        project_name = project["full_name"]

        ayon_project = ayon_api.get_project(project_name)
        if not ayon_project:
            return {
                "message": f"Project '{project_name}' not found in AYON.",
                "success": False,
            }

        folder_to_folder = []
        task_to_folder = []
        folder_to_task = []
        task_to_task = []

        for link_type in ayon_project["linkTypes"]:
            link_type_name = link_type["linkType"]
            input_type = link_type["inputType"]
            output_type = link_type["outputType"]
            item = {"value": link_type_name, "label": link_type_name}
            if input_type == "folder" and output_type == "folder":
                folder_to_folder.append(item)
            elif input_type == "folder" and output_type == "task":
                folder_to_task.append(item)
            elif input_type == "task" and output_type == "folder":
                task_to_folder.append(item)
            elif input_type == "task" and output_type == "task":
                task_to_task.append(item)

        for items in (
            folder_to_folder,
            task_to_folder,
            folder_to_task,
            task_to_task,
        ):
            items.append({"value": "__skip__", "label": "< Skip >"})

        items = [
            {
                "type": "label",
                "value": "## Link types ##",
            },
            {
                "label": "Folder to folder",
                "type": "enumerator",
                "name": "folder_to_folder",
                "data": folder_to_folder,
                "value": folder_to_folder[0]["value"],
            },
            {
                "label": "Folder to task",
                "type": "enumerator",
                "name": "folder_to_task",
                "data": folder_to_task,
                "value": folder_to_task[0]["value"],
            },
            {
                "label": "Task to folder",
                "type": "enumerator",
                "name": "task_to_folder",
                "data": task_to_folder,
                "value": task_to_folder[0]["value"],
            },
            {
                "label": "Task to task",
                "type": "enumerator",
                "name": "task_to_task",
                "data": task_to_task,
                "value": task_to_task[0]["value"],
            },
        ]

        return {
            "type": "form",
            "items": items,
            "title": "Select AYON link type to synchronize as",
            "submit_button_label": "Confirm",
        }

    def launch(self, session, entities, event):
        self.log.info("Synchronization begins")

        project = self.get_project_from_entity(entities[0])
        project_name = project["full_name"]

        ayon_project = ayon_api.get_project(project_name)
        if not ayon_project:
            return {
                "message": f"Project '{project_name}' not found in AYON.",
                "success": False,
            }

        values = event["data"]["values"]
        folder_to_folder = values["folder_to_folder"]
        folder_to_task = values["folder_to_task"]
        task_to_folder = values["task_to_folder"]
        task_to_task = values["task_to_task"]
        if folder_to_folder == "__skip__":
            folder_to_folder = None
        if folder_to_task == "__skip__":
            folder_to_task = None
        if task_to_folder == "__skip__":
            task_to_folder = None
        if task_to_task == "__skip__":
            task_to_task = None

        if not any((
            folder_to_folder,
            folder_to_task,
            task_to_folder,
            task_to_task
        )):
            return {
                "message": "No link type to sync selected",
                "success": False,
            }

        ayon_id_attr_conf = session.query(
            "select id, key from CustomAttributeConfiguration"
            f" where key is '{CUST_ATTR_KEY_SERVER_ID}'"
        ).first()
        if not ayon_id_attr_conf:
            return {
                "message": "Didn't find AYON id attribute",
                "success": False,
            }

        object_id_by_name = {
            object_type["name"].lower(): object_type["id"]
            for object_type in session.query(
                "select id, name from ObjectType"
            ).all()
        }
        task_type_id = object_id_by_name["task"]

        project_id = project["id"]
        entities = list(session.query(
            "select id, object_type_id from TypedContext"
            f" where project_id is '{project_id}'"
        ).all())
        entities_by_id = {
            entity["id"]: entity
            for entity in entities
        }
        ftrack_task_ids = {
            entity["id"]
            for entity in entities
            if entity["object_type_id"] == task_type_id
        }
        ft_links = []
        for chunk in create_chunks(entities_by_id.keys()):
            joined_ids = self.join_filter_values(chunk)
            for link in session.query(
                "select from_id, to_id from TypedContextLink"
                f" where from_id in ({joined_ids})"
            ):
                from_id = link["from_id"]
                to_id = link["to_id"]
                if from_id != to_id:
                    ft_links.append((from_id, to_id))

        all_important_ids = set()
        for from_id, to_id in ft_links:
            all_important_ids.add(from_id)
            all_important_ids.add(to_id)

        ayon_id_attr_conf_id = ayon_id_attr_conf["id"]
        value_items = []
        for chunk in create_chunks(all_important_ids):
            joined_ids = self.join_filter_values(chunk)
            value_items.extend(session.query(
                "select entity_id, value from CustomAttributeValue"
                f" where configuration_id is '{ayon_id_attr_conf_id}'"
                f" and entity_id in ({joined_ids})"
            ))

        ftrack_ayon_mapping = {}
        for value_item in value_items:
            ayon_id = value_item["value"]
            if ayon_id:
                ftrack_ayon_mapping[value_item["entity_id"]] = ayon_id

        links_to_create = []
        for from_id, to_id in ft_links:
            from_ayon_id = ftrack_ayon_mapping.get(from_id)
            to_ayon_id = ftrack_ayon_mapping.get(to_id)
            if not from_ayon_id or not to_ayon_id:
                continue

            from_is_task = from_id in ftrack_task_ids
            to_is_task = to_id in ftrack_task_ids
            if from_is_task and to_is_task:
                link_type_name = task_to_task
            elif from_is_task:
                link_type_name = task_to_folder
            elif to_is_task:
                link_type_name = folder_to_task
            else:
                link_type_name = folder_to_folder

            if link_type_name:
                links_to_create.append((
                    link_type_name,
                    from_ayon_id,
                    "task" if from_is_task else "folder",
                    to_ayon_id,
                    "task" if to_is_task else "folder",
                ))

        existing_links = self._get_existing_links(
            project_name, links_to_create
        )
        created = 0
        failed = 0
        for link_info in links_to_create:
            link_type_name, from_ayon_id, _, to_ayon_id, _ = link_info
            if (from_ayon_id, link_type_name, to_ayon_id) in existing_links:
                continue
            try:
                ayon_api.create_link(project_name, *link_info)
                created += 1
            except Exception:
                failed += 1
                self.log.warning(
                    f"Failed to create '{link_type_name}' link"
                    f" from '{from_ayon_id}' to '{to_ayon_id}'.",
                    exc_info=True,
                )

        self.log.info("Synchronization finished")
        message = f"Created {created} links."
        if failed:
            message += f" Failed to create {failed} links, check logs."
        return {
            "message": message,
            "success": not failed,
        }

    def _get_existing_links(self, project_name, links_to_create):
        """Get links that already exist in AYON.

        Returns:
            set[tuple[str, str, str]]: Input entity id, link type name and
                output entity id of existing links.

        """
        ids_by_entity_type = collections.defaultdict(set)
        link_types = set()
        for link_type_name, from_id, from_type, _, _ in links_to_create:
            ids_by_entity_type[from_type].add(from_id)
            link_types.add(link_type_name)

        existing_links = set()
        for entity_type, entity_ids in ids_by_entity_type.items():
            links_by_id = ayon_api.get_entities_links(
                project_name,
                entity_type,
                entity_ids=entity_ids,
                link_types=link_types,
                link_direction="out",
            )
            for entity_id, links in links_by_id.items():
                for link in links:
                    existing_links.add(
                        (entity_id, link["linkType"], link["entityId"])
                    )
        return existing_links
